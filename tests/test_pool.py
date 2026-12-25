# SPDX-License-Identifier: LicenseRef-MITNC-1.0

"""Unit tests for rotapool.Pool, parametrized over the three operation shapes.

A single ``async def`` body expresses the work for every test; the ``ops`` fixture
wraps it into each shape the pool supports:

- ``coroutine`` -- the body coroutine is returned directly (pool wraps it in a Task,
  so younger-sibling cancellation works).
- ``awaitable`` -- the body is wrapped in a plain ``__await__`` object with no
  ``.cancel()`` handle (cancellation of this usage is a best-effort no-op).
- ``future`` -- the body is driven by a tracked background task that resolves an
  ``asyncio.Future`` (cancellable directly via ``.cancel()``).

Tests that do not exercise an operation (construction/strategy validation, the
non-awaitable TypeError, and the self-contained multi-shape ``use()`` test) are not
parametrized and run once.

E1 and E5 are the documented inversions: with no ``.cancel()`` handle the awaitable
shape cannot cancel an in-flight usage, so the would-be cancel target runs to natural
completion instead. Those two tests branch on ``ops.shape`` for both the operation
construction and the assertions.
"""

from __future__ import annotations

import asyncio
import logging
import re
import threading
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Coroutine, Generator
from typing import Any, Generic, TypeVar, cast

import pytest

from rotapool import (
    CooldownResource,
    DisableResource,
    Pool,
    PoolExhausted,
    PoolStats,
    Resource,
    ResourceStats,
    RetryOperation,
)
from rotapool.models import RESOURCE_STATUSES, Usage

FAST_TABLE = (0.05, 0.10, 0.15, 0.20)


class _VirtualClock:
    def __init__(self) -> None:
        self.t = 0.0
        self._sleepers: list[tuple[float, asyncio.Future[None]]] = []

    def now(self) -> float:
        return self.t

    @property
    def n_sleepers(self) -> int:
        return sum(1 for _, fut in self._sleepers if not fut.done())

    def advance(self, dt: float) -> None:
        self.t += dt
        left: list[tuple[float, asyncio.Future[None]]] = []
        for when, fut in self._sleepers:
            if fut.done():
                continue
            if when <= self.t:
                fut.set_result(None)
            else:
                left.append((when, fut))
        self._sleepers = left

    async def sleep(self, delay: float) -> None:
        if delay <= 0:
            await asyncio.sleep(0)
            return
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self._sleepers.append((self.t + delay, fut))
        try:
            await fut
        except asyncio.CancelledError:
            if not fut.done():
                fut.cancel()
            raise


_T = TypeVar("_T")

# Strong-ref set so the body tasks driving futures are not GC'd before they resolve.
# `_spawn` registers a task here and removes it on completion.
_BG_TASKS: set[asyncio.Task[Any]] = set()


def _spawn(coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
    task = asyncio.create_task(coro)
    _BG_TASKS.add(task)
    task.add_done_callback(_BG_TASKS.discard)
    return task


class _Aw(Generic[_T]):
    """Minimal awaitable wrapping a coroutine, without a `.cancel()` handle.

    The framework awaits this directly and has no way to cancel it -- by design,
    so the awaitable shape tests the best-effort branch of cancellation.
    """

    def __init__(self, coro: Coroutine[Any, Any, _T]) -> None:
        self._coro = coro

    def __await__(self) -> Generator[Any, Any, _T]:
        return self._coro.__await__()


def _coro_to_future(coro: Coroutine[Any, Any, _T]) -> asyncio.Future[_T]:
    """Drive `coro` in a background task that resolves a fresh Future.

    Decoupling the body from the Future mirrors real Future-returning APIs: when the
    framework cancels the Future via `.cancel()`, the body keeps running but its result
    is dropped (the `fut.done()` guards no-op on an already-cancelled Future).
    """
    fut: asyncio.Future[_T] = asyncio.get_event_loop().create_future()

    async def _drive() -> None:
        try:
            result = await coro
        except Exception as exc:
            if not fut.done():
                fut.set_exception(exc)
        else:
            if not fut.done():
                fut.set_result(result)

    _spawn(_drive())
    return fut


Operation = Callable[[Resource[str]], Awaitable[_T]]
OpBody = Callable[[Resource[str]], Coroutine[Any, Any, _T]]


class Ops:
    """Builds operations of one shape (coroutine / awaitable / future) from a body."""

    def __init__(self, shape: str) -> None:
        self.shape = shape

    def op(self, body: OpBody[_T]) -> Operation[_T]:
        """Wrap an ``async def`` body into the shape-appropriate operation callable."""
        if self.shape == "coroutine":

            def _coro_op(r: Resource[str]) -> Awaitable[_T]:
                return body(r)

            return _coro_op

        if self.shape == "awaitable":

            def _aw_op(r: Resource[str]) -> Awaitable[_T]:
                return _Aw(body(r))

            return _aw_op

        def _fut_op(r: Resource[str]) -> Awaitable[_T]:
            return _coro_to_future(body(r))

        return _fut_op

    def identity(self) -> Operation[str]:
        """Operation that returns ``resource.value``."""

        async def body(r: Resource[str]) -> str:  # NOSONAR
            return r.value

        return self.op(body)

    def raising(self, make_exc: Callable[[], BaseException]) -> Operation[Any]:
        """Operation that raises a fresh exception from ``make_exc`` each call."""

        async def body(_: Resource[str]) -> Any:
            raise make_exc()

        return self.op(body)

    def never(self) -> Operation[Any]:
        """Operation that blocks until cancelled (or the outer run() is cancelled)."""
        if self.shape == "future":

            def _bare_future(_: Resource[str]) -> Awaitable[Any]:
                return asyncio.get_event_loop().create_future()

            return _bare_future

        async def body(_: Resource[str]) -> Any:
            await asyncio.Event().wait()

        return self.op(body)


def _res(n: int, **kw: Any) -> list[Resource[str]]:
    return [Resource(resource_id=f"r{i}", value=f"v{i}", **kw) for i in range(n)]


async def _never(_: Resource[str]) -> Any:
    await asyncio.Event().wait()


@pytest.fixture(params=["coroutine", "awaitable", "future"])
def ops(request: pytest.FixtureRequest) -> Ops:
    return Ops(cast(str, request.param))


# ===================================================================
# Group A — Selection & fairness
# ===================================================================


class TestSelection:
    async def test_a1_round_robin_fairness_concurrent(self, ops: Ops) -> None:
        """6 concurrent ops on 3 healthy resources → each used exactly 2x."""
        pool = Pool(resources=_res(3), cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()
        gate = asyncio.Event()

        async def body(r: Resource[str]) -> str:
            tally[r.resource_id] += 1
            await gate.wait()
            return r.resource_id

        op = pool.use()(ops.op(body))
        tasks = [asyncio.create_task(cast("Any", op())) for _ in range(6)]
        await asyncio.sleep(0.05)
        gate.set()
        results = await asyncio.gather(*tasks)

        assert sorted(results) == sorted(["r0", "r0", "r1", "r1", "r2", "r2"])
        assert dict(tally) == {"r0": 2, "r1": 2, "r2": 2}

    async def test_a2_prefers_fewest_inflight_then_oldest(self, ops: Ops) -> None:
        """Pick fewest in-flight; break ties by oldest last_acquired_at."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        hold = asyncio.Event()
        acquired: list[str] = []

        async def body(r: Resource[str]) -> str:
            acquired.append(r.resource_id)
            await hold.wait()
            return r.resource_id

        op = ops.op(body)
        t0 = asyncio.create_task(pool.run(op))
        t1 = asyncio.create_task(pool.run(op))
        await asyncio.sleep(0.05)
        assert set(acquired) == {"r0", "r1"}

        hold.set()
        await asyncio.gather(t0, t1)

        acquired.clear()

        async def quick(r: Resource[str]) -> str:  # NOSONAR
            acquired.append(r.resource_id)
            return r.resource_id

        result = await pool.run(ops.op(quick))
        assert result == "r0"

    async def test_a3_primary_backup_prefers_first_eligible(self, ops: Ops) -> None:
        """primary_backup: pick the first eligible resource in list order."""
        pool = Pool(
            resources=_res(3),
            cooldown_table=FAST_TABLE,
            strategy="primary_backup",
        )
        # All healthy: every call should land on r0.
        results = [await pool.run(ops.identity()) for _ in range(5)]
        assert results == ["v0", "v0", "v0", "v0", "v0"]

        # When r0 is at capacity, r1 is chosen; r2 stays untouched.
        cap_pool: Pool[str] = Pool(
            resources=[
                Resource(resource_id="r0", value="v0", max_in_flight=1),
                Resource(resource_id="r1", value="v1"),
                Resource(resource_id="r2", value="v2"),
            ],
            cooldown_table=FAST_TABLE,
            strategy="primary_backup",
        )
        hold = asyncio.Event()
        acquired: list[str] = []

        async def body(r: Resource[str]) -> str:
            acquired.append(r.resource_id)
            await hold.wait()
            return r.resource_id

        op = ops.op(body)
        t0 = asyncio.create_task(cap_pool.run(op))
        t1 = asyncio.create_task(cap_pool.run(op))
        await asyncio.sleep(0.05)
        assert acquired == ["r0", "r1"]
        hold.set()
        await asyncio.gather(t0, t1)

    def test_a4_invalid_strategy_raises(self) -> None:
        """Pool rejects unknown strategy strings at construction."""
        with pytest.raises(ValueError, match="strategy must be"):
            Pool(resources=_res(1), strategy="bogus")  # type: ignore[arg-type]


# ===================================================================
# Group B — Retry & transparent failover
# ===================================================================


class TestRetry:
    async def test_b1_transparent_failover(self, ops: Ops) -> None:
        """Cooldown on first two resources; third succeeds. Caller is unaware."""
        pool = Pool(resources=_res(3), cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()

        async def body(r: Resource[str]) -> str:  # NOSONAR
            tally[r.resource_id] += 1
            if r.resource_id in ("r0", "r1"):
                raise CooldownResource(reason="busy")
            return r.value

        result = await pool.run(ops.op(body))
        assert result == "v2"
        assert tally == {"r0": 1, "r1": 1, "r2": 1}

    async def test_b2_pool_exhausted_all_out(self, ops: Ops) -> None:
        """All resources unusable → PoolExhausted with last error info."""
        pool = Pool(resources=_res(3), max_attempts=3, cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()

        async def body(r: Resource[str]) -> Any:  # NOSONAR
            tally[r.resource_id] += 1
            if r.resource_id == "r0":
                raise DisableResource(reason="dead")
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted, match="max_attempts=3 exhausted"):
            await pool.run(ops.op(body), retry_delay=0.01)

        assert set(tally.keys()) == {"r0", "r1", "r2"}

    async def test_b3_max_attempts_hard_cap(self, ops: Ops) -> None:
        """max_attempts=2 with 3 resources → third never accessed."""
        pool = Pool(resources=_res(3), max_attempts=2, cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()

        async def body(r: Resource[str]) -> Any:  # NOSONAR
            tally[r.resource_id] += 1
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted, match="max_attempts=2 exhausted"):
            await pool.run(ops.op(body), retry_delay=0.01)

        assert "r2" not in tally

    async def test_b4_deadline_already_past(self, ops: Ops) -> None:
        """Deadline in the past → immediate PoolExhausted, no op invoked."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        called = False

        async def body(_: Resource[str]) -> str:  # NOSONAR
            nonlocal called
            called = True
            return "x"

        with pytest.raises(PoolExhausted, match="deadline exceeded after 0"):
            await pool.run(ops.op(body), deadline=time.monotonic() - 1)

        assert not called

    async def test_b5_deadline_crossed_mid_retry(self, ops: Ops) -> None:
        """Deadline crossed between attempts → PoolExhausted."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()

        async def body(r: Resource[str]) -> Any:  # NOSONAR
            tally[r.resource_id] += 1
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted, match="deadline exceeded after"):
            await pool.run(
                ops.op(body), deadline=time.monotonic() + 0.02, retry_delay=0.05
            )

        assert sum(tally.values()) >= 1

    async def test_b6_retry_operation_does_not_cool(self) -> None:
        pool = Pool(resources=_res(3), max_attempts=3, cooldown_table=FAST_TABLE)
        n = {"i": 0}

        async def op(r: Resource[str]) -> str:
            n["i"] += 1
            if n["i"] < 3:
                raise RetryOperation(reason="timeout")
            return r.value

        assert await pool.run(op, retry_delay=0) in {"v0", "v1", "v2"}
        snap = pool.snapshot()["r0"]
        assert snap["status"] == "healthy"
        assert snap["consecutive_cooldown"] == 0
        assert pool.stats().retries == 2
        assert pool.stats().cooldowns == 0
        assert n["i"] == 3

    async def test_b7_retry_operation_exhausts(self) -> None:
        pool = Pool(resources=_res(3), max_attempts=3, cooldown_table=FAST_TABLE)

        async def op(_: Resource[str]) -> str:
            raise RetryOperation(reason="timeout")

        with pytest.raises(PoolExhausted) as ei:
            await pool.run(op, retry_delay=0)
        assert "RetryOperation" in repr(ei.value)
        assert pool.stats().retries == 3
        assert all(row["status"] == "healthy" for row in pool.snapshot().values())

    async def test_b8_timeout_error_still_no_retry(self) -> None:
        pool = Pool(resources=_res(2), max_attempts=3, cooldown_table=FAST_TABLE)
        seen: list[str] = []

        async def op(r: Resource[str]) -> str:
            seen.append(r.resource_id)
            raise TimeoutError("proxy dead")

        with pytest.raises(TimeoutError):
            await pool.run(op, retry_delay=0)
        assert seen == ["r0"]
        assert pool.stats().retries == 0
        assert pool.stats().runs_error == 1


# ===================================================================
# Group C — Cooldown semantics
# ===================================================================


class TestCooldown:
    async def test_c1_escalation_walks_table(self, ops: Ops) -> None:
        """Consecutive cooldowns escalate through the table."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        op = ops.raising(lambda: CooldownResource(reason="hot"))

        for i, expected_cd in enumerate(FAST_TABLE, start=1):
            with pytest.raises(PoolExhausted):
                await pool.run(op, max_attempts=1)

            snap = pool.snapshot()["r0"]
            assert snap["consecutive_cooldown"] == i
            assert snap["cooldown_seconds_remaining"] == pytest.approx(
                expected_cd, abs=0.02
            )
            assert snap["status"] == "cooling_down"

            await asyncio.sleep(FAST_TABLE[i - 1] + 0.02)

    async def test_c2_explicit_cooldown_overrides_table(self, ops: Ops) -> None:
        """CooldownResource(cooldown_seconds=N) ignores the table."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        op = ops.raising(
            lambda: CooldownResource(cooldown_seconds=10.0, reason="custom")
        )

        with pytest.raises(PoolExhausted):
            await pool.run(op, max_attempts=1)

        assert pool.snapshot()["r0"]["cooldown_seconds_remaining"] == pytest.approx(
            10.0, abs=0.1
        )

    async def test_c3_success_resets_cooldown(self, ops: Ops) -> None:
        """Successful op resets consecutive_cooldown and clears cooldown state."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(
                ops.raising(lambda: CooldownResource(reason="hot")), max_attempts=1
            )

        assert pool.snapshot()["r0"]["consecutive_cooldown"] == 1

        await asyncio.sleep(FAST_TABLE[0] + 0.02)

        result = await pool.run(ops.identity())
        assert result == "v0"
        snap = pool.snapshot()["r0"]
        assert snap["consecutive_cooldown"] == 0
        assert snap["cooldown_seconds_remaining"] == pytest.approx(0.0)
        assert snap["status"] == "healthy"

    async def test_c4_older_success_preserves_younger_cooldown(self, ops: Ops) -> None:
        """Regression: older usage's OK must not wipe a younger usage's cooldown."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        older_started = asyncio.Event()
        younger_fired = asyncio.Event()
        release_older = asyncio.Event()

        async def older_body(_: Resource[str]) -> str:
            older_started.set()
            await younger_fired.wait()
            await release_older.wait()
            return "older-ok"

        async def younger_body(_: Resource[str]) -> Any:  # NOSONAR
            younger_fired.set()
            raise CooldownResource(reason="hot")

        older_task = asyncio.create_task(pool.run(ops.op(older_body)))
        await older_started.wait()

        with pytest.raises(PoolExhausted):
            await pool.run(ops.op(younger_body), max_attempts=1)

        release_older.set()
        await older_task

        snap = pool.snapshot()["r0"]
        assert snap["status"] == "cooling_down"
        assert snap["consecutive_cooldown"] >= 1
        assert snap["cooldown_seconds_remaining"] > 0

    async def test_c5_cooling_auto_revives(self, ops: Ops) -> None:
        """Resource in cooling_down revives to healthy after cooldown expires."""
        pool = Pool(resources=_res(1), cooldown_table=(0.02,))

        with pytest.raises(PoolExhausted):
            await pool.run(
                ops.raising(lambda: CooldownResource(reason="hot")), max_attempts=1
            )

        assert pool.snapshot()["r0"]["status"] == "cooling_down"

        await asyncio.sleep(0.04)

        result = await pool.run(ops.identity())
        assert result == "v0"
        assert pool.snapshot()["r0"]["status"] == "healthy"

    async def test_c6_short_explicit_cooldown_does_not_shorten(self) -> None:
        """An explicit cooldown is a floor. A short Retry-After from an older
        in-flight usage must not pull an already-longer cooldown forward."""
        clock = _VirtualClock()
        pool = Pool(resources=_res(1), cooldown_table=(30.0,), max_attempts=1)
        pool._now = clock.now  # noqa: SLF001
        pool._sleep = clock.sleep  # noqa: SLF001
        older_hold = asyncio.Event()

        async def older(_: Resource[str]) -> str:
            await older_hold.wait()
            raise CooldownResource(cooldown_seconds=1.0)

        async def younger(_: Resource[str]) -> str:
            raise CooldownResource(cooldown_seconds=30.0)

        older_t = asyncio.create_task(pool.run(older))
        await asyncio.sleep(0)
        with pytest.raises(PoolExhausted):
            await pool.run(younger)
        assert pool.snapshot()["r0"]["cooldown_seconds_remaining"] == pytest.approx(
            30.0
        )

        older_hold.set()
        with pytest.raises(PoolExhausted):
            await older_t
        assert pool.snapshot()["r0"]["cooldown_seconds_remaining"] == pytest.approx(
            30.0
        )


# ===================================================================
# Group D — Disable semantics
# ===================================================================


class TestDisable:
    async def test_d1_disable_is_permanent(self, ops: Ops) -> None:
        """Disabled resource is never reselected."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()

        async def body(r: Resource[str]) -> str:  # NOSONAR
            tally[r.resource_id] += 1
            if r.resource_id == "r0":
                raise DisableResource(reason="dead")
            return r.value

        op = ops.op(body)
        result = await pool.run(op)
        assert result == "v1"

        for _ in range(3):
            assert (await pool.run(op)) == "v1"

        assert tally["r0"] == 1
        assert tally["r1"] == 4

    async def test_d2_disabled_final_despite_concurrent_ok_and_cooldown(
        self, ops: Ops
    ) -> None:
        """`_on_ok` AND `_on_cooldown` cannot reactivate a disabled resource.

        Two usages acquired before disable: an older one that returns OK (hits the
        `_on_ok` no-reset branch) and a younger one that raises CooldownResource
        (hits `_on_cooldown`'s disabled-skip early return).
        """
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        older_started = asyncio.Event()
        cooler_started = asyncio.Event()
        proceed = asyncio.Event()

        async def older_body(_: Resource[str]) -> str:
            older_started.set()
            await proceed.wait()
            return "older-ok"

        async def cooler_body(_: Resource[str]) -> Any:
            cooler_started.set()
            await proceed.wait()
            raise CooldownResource(reason="hot")

        older_task = asyncio.create_task(pool.run(ops.op(older_body)))
        await older_started.wait()
        cooler_task = asyncio.create_task(pool.run(ops.op(cooler_body)))
        await cooler_started.wait()

        with pytest.raises(PoolExhausted):
            await pool.run(
                ops.raising(lambda: DisableResource(reason="dead")), max_attempts=1
            )
        assert pool.snapshot()["r0"]["status"] == "disabled"

        proceed.set()
        assert (await older_task) == "older-ok"
        with pytest.raises(PoolExhausted):
            await cooler_task

        snap = pool.snapshot()["r0"]
        assert snap["status"] == "disabled"
        # _on_cooldown's early return left consecutive_cooldown unchanged.
        assert snap["consecutive_cooldown"] == 0


# ===================================================================
# Group E — In-flight cancellation (younger-only, best-effort)
# ===================================================================


class TestCancellation:
    async def test_e1_younger_cancelled_on_cooldown(self, ops: Ops) -> None:
        """Middle worker raises CooldownResource; youngest is cancelled.

        Inverted for the awaitable shape: with no cancel handle the youngest sibling
        runs to natural completion instead of being cancelled.
        """
        pool = Pool(resources=_res(1), max_attempts=3, cooldown_table=FAST_TABLE)

        youngest_cancelled = False
        youngest_completed = False
        oldest_started = asyncio.Event()
        middle_started = asyncio.Event()

        async def oldest_body(_: Resource[str]) -> str:
            oldest_started.set()
            await middle_started.wait()
            await asyncio.sleep(0.2)
            return "oldest-ok"

        async def middle_body(_: Resource[str]) -> Any:
            middle_started.set()
            await asyncio.sleep(0.03)
            raise CooldownResource(cooldown_seconds=10.0, reason="hot")

        youngest_op: Operation[Any]
        if ops.shape == "awaitable":

            async def youngest_runs(_: Resource[str]) -> str:
                nonlocal youngest_completed
                await asyncio.sleep(0.15)
                youngest_completed = True
                return "youngest-ok"

            youngest_op = ops.op(youngest_runs)
        elif ops.shape == "coroutine":

            async def youngest_catches(_: Resource[str]) -> str:
                nonlocal youngest_cancelled
                try:
                    await asyncio.sleep(1.0)
                    return "youngest-ok"
                except asyncio.CancelledError:
                    youngest_cancelled = True
                    raise

            youngest_op = ops.op(youngest_catches)
        else:

            def youngest_future(_: Resource[str]) -> asyncio.Future[str]:
                # The framework cancels the Future via .cancel(); detect that via a
                # done callback (a body task would be decoupled from cancellation).
                fut: asyncio.Future[str] = asyncio.get_event_loop().create_future()

                def on_done(f: asyncio.Future[str]) -> None:
                    nonlocal youngest_cancelled
                    if f.cancelled():
                        youngest_cancelled = True

                fut.add_done_callback(on_done)
                return fut

            youngest_op = youngest_future

        oldest_task = asyncio.create_task(pool.run(ops.op(oldest_body)))
        await oldest_started.wait()

        middle_task = asyncio.create_task(pool.run(ops.op(middle_body)))
        await middle_started.wait()

        youngest_task = asyncio.create_task(pool.run(youngest_op))
        await asyncio.sleep(0.01)

        oldest_result = await oldest_task

        with pytest.raises((PoolExhausted, asyncio.CancelledError)):
            await middle_task

        if ops.shape == "awaitable":
            # Awaitable inversion: no cancel handle → youngest runs to completion.
            assert (await youngest_task) == "youngest-ok"
            assert youngest_completed
        else:
            with pytest.raises((PoolExhausted, asyncio.CancelledError)):
                await youngest_task
            assert youngest_cancelled

        assert oldest_result == "oldest-ok"
        assert pool.snapshot()["r0"]["in_flight"] == 0

    async def test_e2_older_not_cancelled_by_younger_failure(self, ops: Ops) -> None:
        """Younger raises CooldownResource; older completes normally."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        older_started = asyncio.Event()
        release_older = asyncio.Event()

        async def older_body(_: Resource[str]) -> str:
            older_started.set()
            await release_older.wait()
            return "older-ok"

        older_task = asyncio.create_task(pool.run(ops.op(older_body)))
        await older_started.wait()

        with pytest.raises(PoolExhausted):
            await pool.run(
                ops.raising(lambda: CooldownResource(reason="hot")), max_attempts=1
            )

        release_older.set()
        assert (await older_task) == "older-ok"

    async def test_e3_triggering_usage_not_cancelled(self, ops: Ops) -> None:
        """The usage that raises CooldownResource is not in the cancel list."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        # If the triggering usage were cancelled, we'd see CancelledError instead
        # of the cooldown branch flowing through to PoolExhausted.
        with pytest.raises(PoolExhausted):
            await pool.run(
                ops.raising(lambda: CooldownResource(reason="hot")), max_attempts=1
            )

    async def test_e4_outer_cancellation_propagates(self, ops: Ops) -> None:
        """Caller cancelling run() → CancelledError re-raised; cleanup runs."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        task = asyncio.create_task(pool.run(ops.never()))
        await asyncio.sleep(0.05)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert pool.snapshot()["r0"]["in_flight"] == 0

    @pytest.mark.parametrize("outer_cancel", [False, True])
    @pytest.mark.parametrize("signal", [CooldownResource, DisableResource])
    async def test_same_turn_sibling_and_outer_cancel(
        self, ops: Ops, outer_cancel: bool, signal: type[Exception]
    ) -> None:
        """A synchronous health hook cancels the caller before it can resume."""
        started = asyncio.Event()
        fail = asyncio.Event()
        attempts: list[str] = []

        def on_change(rid: str, old: str, new: str, seq: int) -> None:
            if outer_cancel:
                waiter.cancel()

        pool = Pool(
            resources=_res(2), strategy="primary_backup", on_state_change=on_change
        )

        async def trigger(_: Resource[str]) -> str:
            await fail.wait()
            raise signal()

        async def operation(r: Resource[str]) -> str:
            attempts.append(r.resource_id)
            if r.resource_id == "r0":
                started.set()
                await asyncio.Event().wait()
            return r.value

        trigger_task = asyncio.create_task(pool.run(trigger, max_attempts=1))
        # Ensure the trigger is older than the usage it will cancel.
        await asyncio.sleep(0)
        waiter = asyncio.create_task(pool.run(ops.op(operation), retry_delay=0))
        await started.wait()
        fail.set()
        with pytest.raises(PoolExhausted):
            await trigger_task
        if outer_cancel:
            with pytest.raises(asyncio.CancelledError):
                await waiter
            assert attempts == ["r0"]
            assert pool.stats().runs_cancelled == 1
        elif ops.shape == "awaitable":
            # Plain awaitables have no sibling cancellation handle.
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        else:
            assert await waiter == "v1"
            assert attempts == ["r0", "r1"]
        assert all(r["in_flight"] == 0 for r in pool.snapshot().values())

    async def test_e5_internal_cancel_swallowed_retried(self, ops: Ops) -> None:
        """Internal CancelledError is swallowed and retried; caller never sees it.

        Inverted for the awaitable shape: with no cancel handle the waiter is not
        cancelled at all -- it runs to natural completion and the caller observes its
        successful result, not a swallowed retry.
        """
        pool = Pool(resources=_res(2), max_attempts=3, cooldown_table=FAST_TABLE)
        # Force every usage onto r0.
        pool._resources["r1"].status = "disabled"

        blocker_started = asyncio.Event()
        blocker_release = asyncio.Event()
        trigger_ready = asyncio.Event()
        waiter_started = asyncio.Event()
        waiter_release = asyncio.Event()  # only used by the awaitable shape
        waiter_cancelled = False
        attempt = 0

        async def blocker_body(_: Resource[str]) -> str:
            blocker_started.set()
            await blocker_release.wait()
            return "blocker-ok"

        async def trigger_body(_: Resource[str]) -> Any:
            trigger_ready.set()
            await asyncio.sleep(0.05)
            raise CooldownResource(cooldown_seconds=10.0, reason="hot")

        waiter_op: Operation[Any]
        if ops.shape == "awaitable":

            async def waiter_runs(r: Resource[str]) -> str:
                waiter_started.set()
                await waiter_release.wait()
                return r.value

            waiter_op = ops.op(waiter_runs)
        elif ops.shape == "coroutine":

            async def waiter_catches(r: Resource[str]) -> str:
                nonlocal attempt, waiter_cancelled
                attempt += 1
                if attempt == 1:
                    waiter_started.set()
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        waiter_cancelled = True
                        raise
                return r.value

            waiter_op = ops.op(waiter_catches)
        else:

            def waiter_future(r: Resource[str]) -> asyncio.Future[str]:
                nonlocal attempt
                attempt += 1
                if attempt == 1:
                    waiter_started.set()
                    fut: asyncio.Future[str] = asyncio.get_event_loop().create_future()

                    def on_done(f: asyncio.Future[str]) -> None:
                        nonlocal waiter_cancelled
                        if f.cancelled():
                            waiter_cancelled = True

                    fut.add_done_callback(on_done)
                    return fut
                done: asyncio.Future[str] = asyncio.get_event_loop().create_future()
                done.set_result(r.value)
                return done

            waiter_op = waiter_future

        blocker_task = asyncio.create_task(pool.run(ops.op(blocker_body)))
        await blocker_started.wait()
        trigger_task = asyncio.create_task(pool.run(ops.op(trigger_body)))
        await trigger_ready.wait()
        waiter_task = asyncio.create_task(pool.run(waiter_op, retry_delay=0.01))
        await waiter_started.wait()

        with pytest.raises((PoolExhausted, asyncio.CancelledError)):
            await trigger_task

        if ops.shape == "awaitable":
            # Awaitable inversion: waiter's cancel was a no-op; it runs naturally
            # and returns its value rather than retrying.
            waiter_release.set()
            assert (await waiter_task) == "v0"
        else:
            # The waiter's internal CancelledError was swallowed; the retry then hit
            # PoolExhausted (r0 cooling, r1 disabled).
            with pytest.raises(PoolExhausted):
                await waiter_task
            assert waiter_cancelled

        blocker_release.set()
        await blocker_task

    async def test_e6_stale_inflight_id_skipped_in_younger_collection(
        self, ops: Ops
    ) -> None:
        """White-box: a stale usage_id in `_inflight_by_resource` (no matching
        record in `_usages`) is silently skipped by `_collect_younger_usages_locked`.
        """
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        # Inject a stale usage_id with no matching Usage record.
        pool._inflight_by_resource.setdefault("r0", set()).add("ghost-id")

        with pytest.raises(PoolExhausted):
            await pool.run(
                ops.raising(lambda: CooldownResource(reason="hot")), max_attempts=1
            )

        snap = pool.snapshot()["r0"]
        assert snap["status"] == "cooling_down"
        assert snap["consecutive_cooldown"] == 1

    async def test_e8_younger_collection_uses_acquisition_order_on_timestamp_ties(
        self,
    ) -> None:
        """White-box: equal acquired_at timestamps still preserve younger ordering."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        same_time = 123.0
        older = Usage(
            usage_id="older",
            request_id="req",
            resource_id="r0",
            acquired_at=same_time,
            acquisition_order=1,
        )
        failed = Usage(
            usage_id="failed",
            request_id="req",
            resource_id="r0",
            acquired_at=same_time,
            acquisition_order=2,
        )
        younger = Usage(
            usage_id="younger",
            request_id="req",
            resource_id="r0",
            acquired_at=same_time,
            acquisition_order=3,
        )
        pool._usages.update({u.usage_id: u for u in (older, failed, younger)})  # pyright: ignore[reportPrivateUsage] # NOSONAR
        pool._inflight_by_resource["r0"] = {
            "older",
            "failed",
            "younger",
        }  # pyright: ignore[reportPrivateUsage] # NOSONAR

        async with pool._lock:  # pyright: ignore[reportPrivateUsage] # NOSONAR
            to_cancel = pool._collect_younger_usages_locked(failed)  # pyright: ignore[reportPrivateUsage] # NOSONAR

        assert to_cancel == [younger]
        assert older.status == "in_flight"
        assert failed.status == "in_flight"
        assert younger.status == "cancelled"

    async def test_e7_external_cancel_propagates_for_uncancellable_awaitable(
        self,
    ) -> None:
        """Awaitable shape only: a sibling cooldown marks the usage 'cancelled' but
        has no handle to actually cancel it. A subsequent CancelledError can therefore
        only be external (caller cancellation) and must propagate, not be swallowed
        as an internal retry.
        """
        pool = Pool(resources=_res(1), max_attempts=3, cooldown_table=FAST_TABLE)

        trigger_started = asyncio.Event()
        waiter_started = asyncio.Event()
        release = asyncio.Event()  # never set; waiter blocks until cancelled

        async def trigger_body(_: Resource[str]) -> Any:
            trigger_started.set()
            await asyncio.sleep(0.05)
            raise CooldownResource(cooldown_seconds=10.0, reason="hot")

        async def waiter_body(_: Resource[str]) -> str:
            waiter_started.set()
            await release.wait()
            return "never"

        def waiter_op(r: Resource[str]) -> Awaitable[str]:
            return _Aw(waiter_body(r))

        trigger_task = asyncio.create_task(pool.run(trigger_body))
        await trigger_started.wait()
        waiter_task = asyncio.create_task(pool.run(waiter_op))
        await waiter_started.wait()

        # Trigger's cooldown marks the younger waiter 'cancelled' (cancel no-ops).
        with pytest.raises(PoolExhausted):
            await trigger_task

        waiter_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter_task

        assert pool.snapshot()["r0"]["in_flight"] == 0

    async def test_e9_cancel_siblings_false_younger_completes(self) -> None:
        """cancel_siblings=False: younger in-flight usage is not cancelled and
        returns success to its own caller (SPEC CANCEL-07).
        """
        pool = Pool(
            resources=_res(2),
            max_attempts=1,
            cooldown_table=FAST_TABLE,
            strategy="primary_backup",
            cancel_siblings=False,
        )
        older_hold = asyncio.Event()
        younger_hold = asyncio.Event()
        younger_started = asyncio.Event()

        async def older_body(r: Resource[str]) -> str:
            await older_hold.wait()
            raise CooldownResource(reason="hot")

        async def younger_body(r: Resource[str]) -> str:
            younger_started.set()
            await younger_hold.wait()
            return r.value

        older_t = asyncio.create_task(pool.run(older_body))
        await asyncio.sleep(0)
        younger_t = asyncio.create_task(pool.run(younger_body))
        await younger_started.wait()
        assert pool.snapshot()["r0"]["in_flight"] == 2

        older_hold.set()
        with pytest.raises(PoolExhausted):
            await older_t
        younger_hold.set()
        assert await younger_t == "v0"
        assert pool.stats().sibling_cancels == 0
        assert pool.stats().runs_ok == 1
        assert pool.stats().runs_exhausted == 1

    async def test_e10_internal_cancel_exhausted_last_error_is_signal(self) -> None:
        """SPEC CANCEL-03: when sibling cancel consumes the last attempt, the
        PoolExhausted message carries a cooldown/disable signal, not CancelledError.
        """
        pool = Pool(
            resources=_res(1),
            max_attempts=1,
            cooldown_table=FAST_TABLE,
        )
        older_hold = asyncio.Event()
        younger_started = asyncio.Event()

        async def older_body(_: Resource[str]) -> str:
            await older_hold.wait()
            raise CooldownResource(reason="hot")

        async def younger_body(_: Resource[str]) -> str:
            younger_started.set()
            await asyncio.Event().wait()
            return "never"

        older_t = asyncio.create_task(pool.run(older_body))
        await asyncio.sleep(0)
        younger_t = asyncio.create_task(pool.run(younger_body))
        await younger_started.wait()
        older_hold.set()
        with pytest.raises(PoolExhausted) as ei:
            await older_t
        with pytest.raises(PoolExhausted) as ey:
            await younger_t
        assert "CancelledError" not in repr(ey.value)
        assert "cancelled by a sibling" in repr(ey.value)
        assert "CooldownResource" in repr(ey.value)
        assert "CancelledError" not in repr(ei.value)


# ===================================================================
# Group F — Concurrency & saturation
# ===================================================================


class TestConcurrency:
    async def test_f1_max_inflight_saturation_fails_fast(self, ops: Ops) -> None:
        """max_in_flight=1 x 2 resources; 3rd worker gets PoolExhausted."""
        pool = Pool(resources=_res(2, max_in_flight=1), cooldown_table=FAST_TABLE)
        hold = asyncio.Event()

        async def body(r: Resource[str]) -> str:
            await hold.wait()
            return r.resource_id

        op = ops.op(body)
        t1 = asyncio.create_task(pool.run(op))
        t2 = asyncio.create_task(pool.run(op))
        await asyncio.sleep(0.05)

        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await pool.run(op)

        hold.set()
        await asyncio.gather(t1, t2)

    async def test_f2_released_capacity_reusable(self, ops: Ops) -> None:
        """After a slot frees up, a new worker can acquire it."""
        pool = Pool(resources=_res(1, max_in_flight=1), cooldown_table=FAST_TABLE)
        release = asyncio.Event()

        async def blocker_body(_: Resource[str]) -> None:
            await release.wait()

        blocker_task = asyncio.create_task(pool.run(ops.op(blocker_body)))
        await asyncio.sleep(0.02)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.identity())

        release.set()
        await blocker_task

        result = await pool.run(ops.identity())
        assert result == "v0"


# ===================================================================
# Group G — Operation-shape contract
# ===================================================================


class TestOperationShape:
    async def test_g1_non_awaitable_raises_typeerror(self) -> None:
        """Returning non-awaitable → TypeError; resource stays healthy."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(TypeError, match="operation must return an Awaitable"):
            await pool.run(cast("Any", lambda _: 42))

        snap = pool.snapshot()["r0"]
        assert snap["status"] == "healthy"
        assert snap["consecutive_cooldown"] == 0

    async def test_g2_business_exception_propagates(self, ops: Ops) -> None:
        """ValueError propagates; resource stays healthy."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(ValueError, match="boom"):
            await pool.run(ops.raising(lambda: ValueError("boom")))

        snap = pool.snapshot()["r0"]
        assert snap["status"] == "healthy"
        assert snap["in_flight"] == 0

    async def test_g3_use_accepts_sync_and_async(self) -> None:
        """@use works with async def, sync returning coroutine, sync returning Future."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        @pool.use()
        async def op_async(r: Resource[str]) -> str:
            return f"async-{r.value}"

        async def _helper(r: Resource[str]) -> str:  # NOSONAR
            return f"coro-{r.value}"

        @pool.use()
        def op_sync_coro(r: Resource[str]):
            return _helper(r)

        @pool.use()
        def op_sync_future(r: Resource[str]):
            fut: asyncio.Future[str] = asyncio.get_event_loop().create_future()
            fut.set_result(f"future-{r.value}")
            return fut

        assert await op_async() == "async-v0"
        assert await op_sync_coro() == "coro-v0"
        assert await op_sync_future() == "future-v0"


# ===================================================================
# Group H — Constructor & API surface
# ===================================================================


class TestAPI:
    def test_h1_empty_pool(self) -> None:
        """Empty pool → ValueError at construction."""
        with pytest.raises(ValueError, match="at least one resource"):
            Pool(resources=[])

    def test_h1b_cancel_siblings_and_probe_must_be_bool(self) -> None:
        with pytest.raises(TypeError, match="cancel_siblings must be bool"):
            Pool(resources=_res(1), cancel_siblings="yes")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="probe_on_recovery must be bool"):
            Pool(resources=_res(1), probe_on_recovery="yes")  # type: ignore[arg-type]

    def test_h2_duplicate_resource_id(self) -> None:
        """Duplicate resource_id in list form → ValueError."""
        with pytest.raises(ValueError, match="Duplicate resource_id"):
            Pool(
                resources=[
                    Resource(resource_id="a", value="x"),
                    Resource(resource_id="a", value="y"),
                ]
            )

    async def test_h3_dict_form_equivalent(self, ops: Ops) -> None:
        """Dict-form constructor behaves identically to list-form."""
        pool = Pool(
            resources={
                "r0": Resource(resource_id="r0", value="v0"),
                "r1": Resource(resource_id="r1", value="v1"),
            },
            cooldown_table=FAST_TABLE,
        )

        results: set[str] = set()
        for _ in range(4):
            results.add(await pool.run(ops.identity()))

        assert results == {"v0", "v1"}

    async def test_h4_request_id_propagated(self, ops: Ops) -> None:
        """request_id is attached to every Usage created during the run."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        captured_rids: list[str] = []

        async def body(r: Resource[str]) -> str:  # NOSONAR
            for u in pool._usages.values():
                captured_rids.append(u.request_id)
            return r.value

        await pool.run(ops.op(body), request_id="req-xyz")
        assert captured_rids
        assert all(rid == "req-xyz" for rid in captured_rids)

    async def test_h5_snapshot_schema(self) -> None:
        """snapshot() returns the documented keys and types."""
        pool = Pool(resources=_res(1, max_in_flight=2), cooldown_table=FAST_TABLE)

        snap = pool.snapshot()
        assert set(snap["r0"].keys()) == {
            "status",
            "in_flight",
            "max_in_flight",
            "consecutive_cooldown",
            "cooldown_seconds_remaining",
            "last_acquired_at",
        }
        assert snap["r0"]["status"] == "healthy"
        assert isinstance(snap["r0"]["in_flight"], int)
        assert snap["r0"]["max_in_flight"] == 2
        assert isinstance(snap["r0"]["consecutive_cooldown"], int)
        assert isinstance(snap["r0"]["cooldown_seconds_remaining"], float)
        assert isinstance(snap["r0"]["last_acquired_at"], float)

        async def cool(_: Resource[str]) -> None:
            raise CooldownResource(reason="hot")

        with pytest.raises(PoolExhausted):
            await pool.run(cool, max_attempts=1)

        snap = pool.snapshot()
        assert snap["r0"]["status"] == "cooling_down"
        assert snap["r0"]["cooldown_seconds_remaining"] > 0

    async def test_h6_use_forwards_args(self) -> None:
        """@use passes positional and keyword args through."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        captured: dict[str, Any] = {}

        @pool.use()
        async def op(r: Resource[str], x: int, y: int, *, opt: int = 1) -> str:
            captured.update(x=x, y=y, opt=opt, rid=r.resource_id)
            return r.value

        result = await op(10, 20, opt=99)
        assert result == "v0"
        assert captured == {"x": 10, "y": 20, "opt": 99, "rid": "r0"}

    async def test_h7_per_call_overrides(self, ops: Ops) -> None:
        """Per-call max_attempts overrides pool-level default."""
        pool = Pool(resources=_res(2), max_attempts=5, cooldown_table=FAST_TABLE)
        tally: Counter[str] = Counter()

        async def body(r: Resource[str]) -> Any:  # NOSONAR
            tally[r.resource_id] += 1
            raise CooldownResource(reason="hot")

        with pytest.raises(PoolExhausted, match="max_attempts=1 exhausted"):
            await pool.run(ops.op(body), max_attempts=1, retry_delay=0.01)

        assert sum(tally.values()) == 1

    def test_h8_construction_rejects_bad_max_attempts(self) -> None:
        """max_attempts < 1 (or NaN) at construction → ValueError. NaN would
        otherwise surface later as `range(nan)` TypeError inside run()."""
        with pytest.raises(ValueError, match="max_attempts must be >= 1"):
            Pool(resources=_res(1), max_attempts=0)
        with pytest.raises(ValueError, match="max_attempts must be >= 1"):
            Pool(
                resources=_res(1),
                max_attempts=float("nan"),  # type: ignore[arg-type]
            )

    def test_h9_construction_rejects_empty_cooldown_table(self) -> None:
        """Empty cooldown_table → ValueError at construction."""
        with pytest.raises(ValueError, match="cooldown_table must contain"):
            Pool(resources=_res(1), cooldown_table=())

    def test_h11_construction_rejects_bad_cooldown_table_entries(self) -> None:
        """Negative, NaN, and infinite cooldown_table entries are rejected."""
        with pytest.raises(
            ValueError, match="cooldown_table entries must be finite and >= 0"
        ):
            Pool(resources=_res(1), cooldown_table=(30.0, -1.0))
        with pytest.raises(
            ValueError, match="cooldown_table entries must be finite and >= 0"
        ):
            Pool(resources=_res(1), cooldown_table=(float("nan"),))
        with pytest.raises(
            ValueError, match="cooldown_table entries must be finite and >= 0"
        ):
            Pool(resources=_res(1), cooldown_table=(float("inf"),))

    def test_h12_dict_key_must_match_resource_id(self) -> None:
        """Dict key differing from resource_id → ValueError at construction.

        A mismatch would silently break health tracking: usages are keyed by
        resource_id, so cooldown/disable lookups would miss the resource.
        """
        with pytest.raises(ValueError, match="does not match resource_id"):
            Pool(resources={"alias": Resource(resource_id="real", value="v")})

    async def test_h10_run_rejects_bad_max_attempts(self) -> None:
        """Per-call max_attempts < 1 (or NaN) → ValueError before any attempt."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def op(r: Resource[str]) -> str:  # NOSONAR
            return r.value

        with pytest.raises(ValueError, match="max_attempts must be >= 1"):
            await pool.run(op, max_attempts=0)
        with pytest.raises(ValueError, match="max_attempts must be >= 1"):
            await pool.run(op, max_attempts=float("nan"))  # type: ignore[arg-type]

    async def test_h13_run_rejects_negative_retry_delay(self) -> None:
        """Per-call retry_delay < 0 or NaN → ValueError before any attempt. NaN
        would otherwise blow up mid-retry inside asyncio.sleep( nan )."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def op(r: Resource[str]) -> str:  # NOSONAR
            return r.value

        with pytest.raises(ValueError, match="retry_delay must be >= 0"):
            await pool.run(op, retry_delay=-0.1)
        with pytest.raises(ValueError, match="retry_delay must be >= 0"):
            await pool.run(op, retry_delay=float("nan"))

    async def test_h14_works_without_agent_readable(self) -> None:
        """agent-readable is optional: with its import blocked, the module falls
        back to the no-op mixin and the pool still runs operations end to end."""
        import importlib
        import sys

        import rotapool.pool as pool_module

        saved = sys.modules.get("agent_readable")
        # A None entry in sys.modules makes `import agent_readable` raise
        # ModuleNotFoundError, exercising the fallback branch.
        sys.modules["agent_readable"] = None  # type: ignore[assignment]
        try:
            reloaded = importlib.reload(pool_module)
            assert "agent_readable" not in reloaded.AgentReadableMixin.__module__

            pool = reloaded.Pool(
                resources=[Resource(resource_id="r0", value="v0")],
                cooldown_table=FAST_TABLE,
            )

            async def op(r: Resource[str]) -> str:  # NOSONAR
                return r.value

            assert await pool.run(op) == "v0"
        finally:
            if saved is None:
                sys.modules.pop("agent_readable", None)
            else:
                sys.modules["agent_readable"] = saved
            importlib.reload(pool_module)

    async def test_h15_retry_delay_is_jittered(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The inter-attempt pause is retry_delay * uniform(0.5, 1.5), so concurrent
        callers failing at the same moment don't retry in lockstep."""
        import random

        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        uniform_args: list[tuple[float, float]] = []
        sleeps: list[float] = []
        real_sleep = asyncio.sleep

        def fake_uniform(a: float, b: float) -> float:
            uniform_args.append((a, b))
            return 1.5

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)
            await real_sleep(0)

        monkeypatch.setattr(random, "uniform", fake_uniform)
        monkeypatch.setattr(asyncio, "sleep", fake_sleep)

        async def op(r: Resource[str]) -> str:  # NOSONAR
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted):
            await pool.run(op, retry_delay=0.2)

        # One sleep between the two attempts; no sleep after the final attempt.
        assert uniform_args == [(0.5, 1.5)]
        assert sleeps == [pytest.approx(0.2 * 1.5)]

    async def test_h18_snapshot_reports_expired_cooldown_as_healthy(self) -> None:
        """An expired cooldown reads as healthy in snapshot() even though the stored
        status only flips lazily on the next _acquire. Snapshot stays read-only."""
        pool = Pool(resources=_res(1), cooldown_table=(0.01,))

        async def op(r: Resource[str]) -> str:  # NOSONAR
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted):
            await pool.run(op, retry_delay=0)

        assert pool.snapshot()["r0"]["status"] == "cooling_down"

        await asyncio.sleep(0.03)
        snap = pool.snapshot()["r0"]
        assert snap["status"] == "healthy"
        assert snap["cooldown_seconds_remaining"] == 0.0
        # Read-only: the stored status still says cooling_down until next acquire.
        assert pool._resources["r0"].status == "cooling_down"  # pyright: ignore[reportPrivateUsage] # NOSONAR

    def test_h16_resource_rejects_empty_resource_id(self) -> None:
        """Empty resource_id → ValueError at Resource construction."""
        with pytest.raises(ValueError, match="resource_id must be a non-empty"):
            Resource(resource_id="", value="v")

    def test_h20_resource_rejects_non_string_resource_id(self) -> None:
        """Non-string resource_id → ValueError at Resource construction."""
        with pytest.raises(ValueError, match="resource_id must be a non-empty"):
            Resource(resource_id=123, value="v")  # type: ignore[arg-type]

    def test_h17_resource_rejects_bad_max_in_flight(self) -> None:
        """max_in_flight < 1 (or NaN) → ValueError at Resource construction; None
        is fine. NaN would make the capacity check always false, i.e. unbounded."""
        with pytest.raises(ValueError, match="max_in_flight must be >= 1 or None"):
            Resource(resource_id="r0", value="v", max_in_flight=0)
        with pytest.raises(ValueError, match="max_in_flight must be >= 1 or None"):
            Resource(
                resource_id="r0",
                value="v",
                max_in_flight=float("nan"),  # type: ignore[arg-type]
            )
        Resource(resource_id="r0", value="v", max_in_flight=None)
        Resource(resource_id="r0", value="v", max_in_flight=1)

    def test_h19_cooldown_resource_rejects_bad_seconds(self) -> None:
        """Negative or NaN cooldown_seconds → ValueError at construction. NaN would
        otherwise poison cooldown_until and leave the resource cooling forever."""
        with pytest.raises(ValueError, match="cooldown_seconds must be >= 0 or None"):
            CooldownResource(cooldown_seconds=-5.0)
        with pytest.raises(ValueError, match="cooldown_seconds must be >= 0 or None"):
            CooldownResource(cooldown_seconds=float("nan"))
        CooldownResource(cooldown_seconds=0.0)
        CooldownResource(cooldown_seconds=None)

    async def test_h21_run_rejects_non_finite_deadline(self) -> None:
        """NaN/inf deadline → ValueError before any attempt. Comparisons against
        non-finite values never fire, so they would silently disable the deadline."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def op(r: Resource[str]) -> str:  # NOSONAR
            return r.value

        for bad in (float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValueError, match="deadline must be a finite"):
                await pool.run(op, deadline=bad)


# ===================================================================
# Group I — Opt-in wait for cooldown
# ===================================================================


class TestWaitForCooldown:
    async def test_i1_waits_out_cooldown_and_succeeds(self, ops: Ops) -> None:
        """All resources cooling + wait_for_cooldown=True → run() sleeps until the
        cooldown expires and succeeds instead of raising PoolExhausted. The deadline
        comfortably outlives the cooldown (the headline use case)."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=0.08)))

        start = time.monotonic()
        result = await pool.run(
            ops.identity(), wait_for_cooldown=True, deadline=start + 5.0, retry_delay=0
        )
        assert result == "v0"
        assert time.monotonic() - start >= 0.05

    async def test_i2_nothing_cooling_raises_immediately(self, ops: Ops) -> None:
        """Only a cooldown gives a known wake-up time: with every resource disabled
        there is nothing to wait on, so PoolExhausted raises at once."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(DisableResource), retry_delay=0)

        start = time.monotonic()
        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await pool.run(ops.identity(), wait_for_cooldown=True)
        assert time.monotonic() - start < 0.05

    async def test_i3_cooldown_past_deadline_raises_immediately(self, ops: Ops) -> None:
        """Earliest cooldown expiry at/after the deadline → raise right away with a
        specific message instead of sleeping out a wait that provably cannot help."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=5.0)))

        start = time.monotonic()
        with pytest.raises(PoolExhausted, match="cooldown ends .* after deadline"):
            await pool.run(
                ops.identity(), wait_for_cooldown=True, deadline=start + 0.05
            )
        assert time.monotonic() - start < 0.05

    async def test_i4_recomputes_wake_when_cooldown_extends(self, ops: Ops) -> None:
        """A failure that lands while the waiter sleeps pushes cooldown_until out;
        on wake the waiter finds the resource still cooling and sleeps again toward
        the new expiry instead of giving up."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        release = asyncio.Event()

        async def slow_cooldown_body(_: Resource[str]) -> None:
            await release.wait()
            raise CooldownResource(cooldown_seconds=0.15)

        older = asyncio.create_task(pool.run(ops.op(slow_cooldown_body)))
        await asyncio.sleep(0.02)

        # A younger usage cools the resource for 0.05s; the older one, being older,
        # is not cancelled and keeps running.
        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=0.05)))

        start = time.monotonic()
        waiter = asyncio.create_task(
            pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0)
        )
        await asyncio.sleep(0.02)
        # While the waiter sleeps toward start+~0.05, the older usage fails and
        # extends the cooldown to ~start+0.17.
        release.set()

        with pytest.raises(PoolExhausted):
            await older
        assert await waiter == "v0"
        assert time.monotonic() - start >= 0.12

    async def test_i5_wake_is_jittered(
        self, ops: Ops, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The waiter's wake-up is jittered to wake + retry_delay * uniform(0, 1),
        so concurrent waiters don't stampede the resource at the exact expiry."""
        import random

        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        uniform_args: list[tuple[float, float]] = []

        def fake_uniform(a: float, b: float) -> float:
            uniform_args.append((a, b))
            return 1.0

        monkeypatch.setattr(random, "uniform", fake_uniform)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=0.05)))

        start = time.monotonic()
        assert (
            await pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0.2)
            == "v0"
        )
        # Full jitter (uniform -> 1.0): slept past the ~0.05s expiry by ~0.2s more.
        assert uniform_args == [(0.0, 1.0)]
        assert time.monotonic() - start >= 0.2

    async def test_i6_admin_enable_wakes_waiter(self, ops: Ops) -> None:
        """enable() interrupts a wait_for_cooldown sleep: the waiter acquires the
        re-enabled resource immediately instead of sleeping out the old cooldown."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=5.0)))

        start = time.monotonic()
        waiter = asyncio.create_task(
            pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0)
        )
        await asyncio.sleep(0.03)
        await pool.enable("r0")

        assert await waiter == "v0"
        assert time.monotonic() - start < 1.0

    async def test_i7_admin_disable_wakes_waiter(self, ops: Ops) -> None:
        """disable() interrupts a wait_for_cooldown sleep: with nothing cooling left
        the waiter fails fast instead of sleeping out a cooldown that no longer
        matters."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=5.0)))

        start = time.monotonic()
        waiter = asyncio.create_task(
            pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0)
        )
        await asyncio.sleep(0.03)
        await pool.disable("r0")

        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await waiter
        assert time.monotonic() - start < 1.0

    async def test_i8_cooldown_apply_wakes_waiter_to_recompute(self) -> None:
        """SPEC RETRY-09: applying a cooldown wakes waiters so they recompute
        expiry instead of sleeping out a stale plan. After an extension, advancing
        only the original duration must not let the waiter succeed.
        """
        clock = _VirtualClock()
        pool = Pool(resources=_res(1), cooldown_table=(10.0,), max_attempts=1)
        pool._now = clock.now  # noqa: SLF001
        pool._sleep = clock.sleep  # noqa: SLF001

        older_hold = asyncio.Event()

        async def older_body(_: Resource[str]) -> str:
            await older_hold.wait()
            raise CooldownResource(cooldown_seconds=30.0)

        async def short_cool(_: Resource[str]) -> str:
            raise CooldownResource(cooldown_seconds=10.0)

        async def ident(r: Resource[str]) -> str:
            return r.value

        older = asyncio.create_task(pool.run(older_body))
        await asyncio.sleep(0)
        with pytest.raises(PoolExhausted):
            await pool.run(short_cool)
        waiter = asyncio.create_task(
            pool.run(ident, wait_for_cooldown=True, retry_delay=0)
        )
        for _ in range(100):
            if clock.n_sleepers:
                break
            await asyncio.sleep(0)
        older_hold.set()
        with pytest.raises(PoolExhausted):
            await older
        for _ in range(50):
            await asyncio.sleep(0)
            wakes = [w for w, f in clock._sleepers if not f.done()]  # noqa: SLF001
            if wakes and min(wakes) >= 29:
                break
        else:
            pytest.fail(
                f"waiter did not re-sleep until ~30s after extension, "
                f"sleepers={clock._sleepers}"  # noqa: SLF001
            )
        clock.advance(10)
        await asyncio.sleep(0)
        assert not waiter.done()
        await pool.enable("r0")
        assert await waiter == "v0"

    async def test_i9_wait_mode_does_not_clamp_budget_to_pool_size(self) -> None:
        """wait_for_cooldown=True: budget is max_attempts, not min(max_attempts, n)."""
        pool = Pool(
            resources=_res(1),
            max_attempts=3,
            cooldown_table=(0.05,),
        )
        n = {"i": 0}

        async def op(r: Resource[str]) -> str:
            n["i"] += 1
            if n["i"] == 1:
                raise CooldownResource(cooldown_seconds=0.05)
            return r.value

        assert await pool.run(op, wait_for_cooldown=True, retry_delay=0) == "v0"
        assert n["i"] == 2

        n2 = {"i": 0}

        async def op_fail(r: Resource[str]) -> str:
            n2["i"] += 1
            raise CooldownResource(cooldown_seconds=0.05)

        with pytest.raises(PoolExhausted):
            await pool.run(
                op_fail, wait_for_cooldown=False, retry_delay=0, max_attempts=3
            )
        assert n2["i"] == 1

    async def test_i10_probe_on_recovery_limits_to_one(self) -> None:
        clock = _VirtualClock()
        pool = Pool(
            resources=[
                Resource(resource_id="r0", value="v0", max_in_flight=10),
                Resource(resource_id="r1", value="v1"),
            ],
            cooldown_table=(5.0,),
            strategy="primary_backup",
            probe_on_recovery=True,
            max_attempts=3,
        )
        pool._now = clock.now  # noqa: SLF001
        pool._sleep = clock.sleep  # noqa: SLF001

        async def cool(_: Resource[str]) -> str:
            raise CooldownResource(cooldown_seconds=5.0)

        with pytest.raises(PoolExhausted):
            await pool.run(cool, max_attempts=1)
        clock.advance(5)
        hold = asyncio.Event()
        hits: list[str] = []

        async def hold_body(r: Resource[str]) -> str:
            hits.append(r.resource_id)
            await hold.wait()
            return r.value

        tasks = [
            asyncio.create_task(pool.run(hold_body, retry_delay=0)) for _ in range(10)
        ]
        for _ in range(200):
            await asyncio.sleep(0)
            if len(hits) >= 10:
                break
        assert hits.count("r0") == 1
        assert hits.count("r1") == 9
        hold.set()
        await asyncio.gather(*tasks)

        # After a probe success, configured cap is restored.
        hits.clear()
        hold2 = asyncio.Event()

        async def hold2_body(r: Resource[str]) -> str:
            hits.append(r.resource_id)
            await hold2.wait()
            return r.value

        tasks = [
            asyncio.create_task(pool.run(hold2_body, retry_delay=0)) for _ in range(10)
        ]
        for _ in range(200):
            await asyncio.sleep(0)
            if len(hits) >= 10:
                break
        assert hits.count("r0") == 10
        hold2.set()
        await asyncio.gather(*tasks)

    async def test_i11_wake_acquires_inside_the_cooldown_loop(self) -> None:
        """After sleeping toward the expiry, the retry _inside_
        _acquire_after_cooldown succeeds on its own -- no admin nudge, no
        bounce back to the outer attempt loop."""
        clock = _VirtualClock()
        pool = Pool(resources=_res(1), cooldown_table=(10.0,), max_attempts=3)
        pool._now = clock.now  # noqa: SLF001
        pool._sleep = clock.sleep  # noqa: SLF001

        calls = {"n": 0}

        async def op(r: Resource[str]) -> str:
            calls["n"] += 1
            if calls["n"] == 1:
                raise CooldownResource(cooldown_seconds=10.0)
            return r.value

        waiter = asyncio.create_task(
            pool.run(op, wait_for_cooldown=True, retry_delay=0)
        )
        for _ in range(100):
            if clock.n_sleepers:
                break
            await asyncio.sleep(0)
        else:
            pytest.fail("waiter never slept toward the cooldown expiry")

        clock.advance(10.0)
        assert await waiter == "v0"
        assert calls["n"] == 2

    async def test_i12_cancelling_a_waiter_mid_sleep_cleans_up_timers(self) -> None:
        """Cancelling run() while it is parked in the cooldown wait propagates
        CancelledError; the race's finally-branch cancels the still-pending
        sleep and pulse tasks."""
        pool = Pool(resources=_res(1), cooldown_table=(30.0,))

        async def cooler(_: Resource[str]) -> str:
            raise CooldownResource(cooldown_seconds=30.0)

        async def ident(r: Resource[str]) -> str:
            return r.value

        with pytest.raises(PoolExhausted):
            await pool.run(cooler, max_attempts=1)

        waiter = asyncio.create_task(
            pool.run(ident, wait_for_cooldown=True, retry_delay=0)
        )
        for _ in range(50):
            await asyncio.sleep(0)
        assert not waiter.done()

        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        for _ in range(5):
            await asyncio.sleep(0)

    async def test_i13_signal_disable_wakes_waiter(self) -> None:
        """A DisableResource signal invalidates a cooldown wait the same way
        admin disable() does: the resource is no longer cooling, so sleeping
        out its old expiry cannot help."""
        clock = _VirtualClock()
        pool = Pool(resources=_res(1), cooldown_table=(30.0,), max_attempts=1)
        pool._now = clock.now  # noqa: SLF001
        pool._sleep = clock.sleep  # noqa: SLF001
        older_hold = asyncio.Event()

        async def older(_: Resource[str]) -> str:
            await older_hold.wait()
            raise DisableResource(reason="revoked")

        async def cool(_: Resource[str]) -> str:
            raise CooldownResource(cooldown_seconds=30.0)

        async def ident(r: Resource[str]) -> str:
            return r.value

        older_t = asyncio.create_task(pool.run(older))
        await asyncio.sleep(0)
        with pytest.raises(PoolExhausted):
            await pool.run(cool)
        waiter = asyncio.create_task(
            pool.run(ident, wait_for_cooldown=True, retry_delay=0)
        )
        for _ in range(100):
            if clock.n_sleepers:
                break
            await asyncio.sleep(0)
        else:
            pytest.fail("waiter never slept toward the cooldown expiry")

        older_hold.set()
        with pytest.raises(PoolExhausted):
            await older_t
        for _ in range(50):
            await asyncio.sleep(0)
            if waiter.done():
                break
        else:
            pytest.fail(
                "DisableResource did not wake the cooldown waiter; "
                f"sleepers={clock._sleepers}"  # noqa: SLF001
            )
        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await waiter


# ===================================================================
# Group J — Admin enable / disable
# ===================================================================


class TestAdminEnableDisable:
    async def test_j1_disable_removes_from_selection(self, ops: Ops) -> None:
        """An admin-disabled resource is never selected until re-enabled."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        await pool.disable("r1")

        assert pool.snapshot()["r1"]["status"] == "disabled"
        for _ in range(4):
            assert await pool.run(ops.identity()) == "v0"

    async def test_j2_enable_restores_disabled_resource(self, ops: Ops) -> None:
        """enable() reverses both DisableResource and admin disable()."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(DisableResource))
        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await pool.run(ops.identity())

        await pool.enable("r0")
        assert await pool.run(ops.identity()) == "v0"
        assert pool.snapshot()["r0"]["status"] == "healthy"

    async def test_j3_enable_clears_cooldown_and_resets_counter(self, ops: Ops) -> None:
        """enable() on a cooling resource makes it eligible immediately and resets
        consecutive_cooldown, so the next failure escalates from the first table
        slot instead of resuming where it left off."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        cooler = ops.raising(lambda: CooldownResource(reason="busy"))

        # Walk the escalation to counter=2 (second table slot, 0.10s).
        with pytest.raises(PoolExhausted):
            await pool.run(cooler)
        await asyncio.sleep(FAST_TABLE[0] + 0.02)
        with pytest.raises(PoolExhausted):
            await pool.run(cooler)
        assert pool.snapshot()["r0"]["consecutive_cooldown"] == 2

        await pool.enable("r0")
        snap = pool.snapshot()["r0"]
        assert snap["status"] == "healthy"
        assert snap["consecutive_cooldown"] == 0

        # Eligible immediately -- no waiting out the ~0.10s that remained.
        start = time.monotonic()
        assert await pool.run(ops.identity()) == "v0"
        assert time.monotonic() - start < 0.05

        # Fresh escalation: next cooldown lands on the first table slot.
        with pytest.raises(PoolExhausted):
            await pool.run(cooler)
        snap = pool.snapshot()["r0"]
        assert snap["consecutive_cooldown"] == 1
        assert snap["cooldown_seconds_remaining"] <= FAST_TABLE[0]

    async def test_j4_disable_lets_inflight_finish(self, ops: Ops) -> None:
        """Admin disable() is policy, not failure evidence: in-flight usages are
        not cancelled and run to natural completion."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        release = asyncio.Event()

        async def body(r: Resource[str]) -> str:
            await release.wait()
            return r.value

        inflight = asyncio.create_task(pool.run(ops.op(body)))
        await asyncio.sleep(0.02)

        await pool.disable("r0")
        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await pool.run(ops.identity())

        release.set()
        assert await inflight == "v0"

    async def test_j5_unknown_resource_id_raises_keyerror(self) -> None:
        """enable()/disable() on an id the pool does not manage → KeyError."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        with pytest.raises(KeyError, match="unknown resource_id"):
            await pool.enable("nope")
        with pytest.raises(KeyError, match="unknown resource_id"):
            await pool.disable("nope")


# ===================================================================
# Group K — Dynamic add
# ===================================================================


class TestDynamicAdd:
    async def test_k1_add_starts_healthy_and_participates_immediately(
        self, ops: Ops
    ) -> None:
        """add() constructs a fresh healthy Resource and makes it selectable."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        assert await pool.run(ops.identity()) == "v0"

        added = await pool.add("r1", "v1", max_in_flight=1)

        assert added.resource_id == "r1"
        assert added.value == "v1"
        assert added.max_in_flight == 1
        assert added.status == "healthy"
        assert added.cooldown_until == 0.0
        assert added.last_acquired_at == 0.0
        assert added.consecutive_cooldown == 0

        snap = pool.snapshot()["r1"]
        assert snap["status"] == "healthy"
        assert snap["in_flight"] == 0
        assert snap["consecutive_cooldown"] == 0
        assert snap["cooldown_seconds_remaining"] == 0.0
        assert snap["last_acquired_at"] == 0.0

        # r0 was acquired before add(); r1's default last_acquired_at=0.0 makes it
        # the oldest healthy candidate and therefore immediately reachable.
        assert await pool.run(ops.identity()) == "v1"

    async def test_k2_add_rejects_duplicate_resource_id(self) -> None:
        """add() preserves the same resource_id uniqueness invariant as init."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(ValueError, match="Duplicate resource_id"):
            await pool.add("r0", "duplicate")

        assert set(pool.snapshot()) == {"r0"}

    async def test_k2b_add_accepts_resource_object(self, ops: Ops) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        added = await pool.add(Resource(resource_id="b", value="w", max_in_flight=2))
        assert added.resource_id == "b"
        assert added.max_in_flight == 2
        await pool.disable("r0")
        assert await pool.run(ops.identity()) == "w"
        with pytest.raises(TypeError, match="do not pass value"):
            await pool.add(Resource(resource_id="c", value="x"), "y")
        with pytest.raises(TypeError, match="value is required"):
            await pool.add("c")  # type: ignore[call-arg]
        with pytest.raises(ValueError, match="Duplicate"):
            await pool.add(Resource(resource_id="b", value="again"))

    async def test_k3_add_appends_under_primary_backup(self, ops: Ops) -> None:
        """primary_backup keeps existing priorities; added resources append last."""
        pool = Pool(
            resources=_res(1),
            cooldown_table=FAST_TABLE,
            strategy="primary_backup",
        )

        await pool.add("r1", "v1")

        for _ in range(3):
            assert await pool.run(ops.identity()) == "v0"

        await pool.disable("r0")
        assert await pool.run(ops.identity()) == "v1"

    async def test_k4_add_wakes_wait_for_cooldown_waiter(self, ops: Ops) -> None:
        """A newly added healthy resource interrupts a cooldown wait."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=5.0)))

        start = time.monotonic()
        waiter = asyncio.create_task(
            pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0)
        )
        await asyncio.sleep(0.03)
        await pool.add("r1", "v1")

        assert await waiter == "v1"
        assert time.monotonic() - start < 1.0


# ===================================================================
# Group L — remove()
# ===================================================================


class TestRemove:
    async def test_l1_remove_drops_from_selection_and_snapshot(self, ops: Ops) -> None:
        """remove() makes the resource invisible to selection and snapshot()."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        await pool.remove("r0")

        assert set(pool.snapshot()) == {"r1"}
        for _ in range(3):
            assert await pool.run(ops.identity()) == "v1"

    async def test_l2_remove_unknown_raises_keyerror(self) -> None:
        """remove() on an id the pool does not manage → KeyError."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        with pytest.raises(KeyError, match="unknown resource_id"):
            await pool.remove("nope")

    async def test_l3_inflight_drains_after_remove(self, ops: Ops) -> None:
        """Like admin disable(), remove() is policy: in-flight usages finish
        naturally instead of being cancelled."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        release = asyncio.Event()

        async def body(r: Resource[str]) -> str:
            await release.wait()
            return r.value

        inflight = asyncio.create_task(pool.run(ops.op(body)))
        await asyncio.sleep(0.02)

        await pool.remove("r0")
        assert set(pool.snapshot()) == set()
        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await pool.run(ops.identity())

        release.set()
        assert await inflight == "v0"

    async def test_l4_late_cooldown_signal_for_removed_resource(self) -> None:
        """A CooldownResource raised by a drained usage of a removed resource
        updates nothing (the resource is gone) and does not crash the run."""
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        release = asyncio.Event()

        async def body(r: Resource[str]) -> str:
            await release.wait()
            if r.resource_id == "r0":
                raise CooldownResource(reason="late signal")
            return r.value

        task = asyncio.create_task(pool.run(body, max_attempts=1))
        await asyncio.sleep(0.02)  # round_robin picks r0 first
        await pool.remove("r0")
        release.set()

        with pytest.raises(PoolExhausted):
            await task
        assert set(pool.snapshot()) == {"r1"}
        assert await pool.run(body) == "v1"

    async def test_l5_remove_wakes_waiter(self, ops: Ops) -> None:
        """A waiter sleeping toward the removed resource's cooldown wakes,
        re-evaluates, and fails fast instead of sleeping out a dead plan."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(cooldown_seconds=5.0)))

        start = time.monotonic()
        waiter = asyncio.create_task(
            pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0)
        )
        await asyncio.sleep(0.03)
        await pool.remove("r0")

        with pytest.raises(PoolExhausted):
            await waiter
        assert time.monotonic() - start < 1.0

    async def test_l6_readd_same_id_starts_fresh(self, ops: Ops) -> None:
        """Removing and re-adding the same id starts from default lifecycle
        state -- the old cooldown history does not carry over."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        with pytest.raises(PoolExhausted):
            await pool.run(ops.raising(lambda: CooldownResource(reason="hot")))
        assert pool.snapshot()["r0"]["consecutive_cooldown"] == 1

        await pool.remove("r0")
        await pool.add("r0", "v0-new")

        snap = pool.snapshot()["r0"]
        assert snap["status"] == "healthy"
        assert snap["consecutive_cooldown"] == 0
        assert await pool.run(ops.identity()) == "v0-new"

    async def test_l7_remove_head_under_primary_backup(self, ops: Ops) -> None:
        """Removing the primary promotes the next resource in pool order."""
        pool = Pool(
            resources=_res(2),
            cooldown_table=FAST_TABLE,
            strategy="primary_backup",
        )
        await pool.remove("r0")
        assert await pool.run(ops.identity()) == "v1"

    async def test_l8_readd_counts_draining_usages(self, ops: Ops) -> None:
        """Usages still draining from a removed resource count toward the
        re-added same-id resource's in_flight (and max_in_flight) until they
        finish -- capacity stays conservative during the overlap."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        release = asyncio.Event()

        async def body(r: Resource[str]) -> str:
            await release.wait()
            return r.value

        inflight = asyncio.create_task(pool.run(ops.op(body)))
        await asyncio.sleep(0.02)
        await pool.remove("r0")
        await pool.add("r0", "v0-new", max_in_flight=1)

        assert pool.snapshot()["r0"]["in_flight"] == 1  # draining usage counts
        with pytest.raises(PoolExhausted, match="no eligible resource"):
            await pool.run(ops.identity())  # already at max_in_flight=1

        release.set()
        assert await inflight == "v0"
        assert pool.snapshot()["r0"]["in_flight"] == 0
        assert await pool.run(ops.identity()) == "v0-new"


# ===================================================================
# Group M — on_state_change hook
# ===================================================================


class TestStateChangeHook:
    @staticmethod
    def _recorder() -> tuple[
        list[tuple[str, str, str]], Callable[[str, str, str, int], None]
    ]:
        """A current-form (4-arg) hook that records only the transition triple.

        Tests that assert on the deprecation of the legacy 3-arg form define
        their own 3-arg hook instead (see test_m11).
        """
        events: list[tuple[str, str, str]] = []

        def hook(resource_id: str, old: str, new: str, seq: int) -> None:
            events.append((resource_id, old, new))

        return events, hook

    async def test_m1_cooldown_fires_transition(self) -> None:
        """CooldownResource → ("r0", "healthy", "cooling_down")."""
        events, hook = self._recorder()
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)

        async def cooler(r: Resource[str]) -> str:
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted):
            await pool.run(cooler)
        assert events == [("r0", "healthy", "cooling_down")]

    async def test_m2_escalation_fires_cooling_to_cooling(self) -> None:
        """A CooldownResource from an older usage landing while the resource is
        already cooling_down is an escalation: delivered with old == new."""
        events, hook = self._recorder()
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)
        older_release = asyncio.Event()
        younger_release = asyncio.Event()

        async def older(r: Resource[str]) -> str:
            await older_release.wait()
            raise CooldownResource(reason="older usage fails later")

        async def younger(r: Resource[str]) -> str:
            await younger_release.wait()
            raise CooldownResource(reason="younger usage fails first")

        older_task = asyncio.create_task(pool.run(older))
        await asyncio.sleep(0.02)
        younger_task = asyncio.create_task(pool.run(younger))
        await asyncio.sleep(0.02)

        younger_release.set()  # healthy -> cooling_down (older is not cancelled)
        await asyncio.sleep(0.02)
        older_release.set()  # escalation while already cooling_down

        with pytest.raises(PoolExhausted):
            await younger_task
        with pytest.raises(PoolExhausted):
            await older_task
        assert events == [
            ("r0", "healthy", "cooling_down"),
            ("r0", "cooling_down", "cooling_down"),
        ]

    async def test_m3_disable_via_signal_and_admin(self) -> None:
        """DisableResource and admin disable() both fire any -> disabled; a
        second disable on the same resource fires nothing."""
        events, hook = self._recorder()
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE, on_state_change=hook)

        async def breaker(r: Resource[str]) -> str:
            raise DisableResource(reason="dead")

        with pytest.raises(PoolExhausted):
            await pool.run(breaker, max_attempts=1)  # r0 -> disabled
        await pool.disable("r1")  # admin: r1 -> disabled
        await pool.disable("r0")  # already disabled: no event

        assert events == [
            ("r0", "healthy", "disabled"),
            ("r1", "healthy", "disabled"),
        ]

    async def test_m4_enable_fires_and_is_idempotent(self) -> None:
        """enable() fires disabled/cooling_down -> healthy on each real flip;
        enabling a healthy resource fires nothing."""
        events, hook = self._recorder()
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)

        await pool.disable("r0")
        await pool.enable("r0")
        await pool.enable("r0")  # no-op

        async def cooler(r: Resource[str]) -> str:
            raise CooldownResource(cooldown_seconds=5.0)

        with pytest.raises(PoolExhausted):
            await pool.run(cooler, max_attempts=1)
        await pool.enable("r0")  # cooling_down -> healthy

        assert events == [
            ("r0", "healthy", "disabled"),
            ("r0", "disabled", "healthy"),
            ("r0", "healthy", "cooling_down"),
            ("r0", "cooling_down", "healthy"),
        ]

    async def test_m5_expiry_fires_at_selection(self) -> None:
        """Lazy cooldown expiry fires cooling_down -> healthy inside _acquire."""
        events, hook = self._recorder()
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)

        async def cooler(r: Resource[str]) -> str:
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted):
            await pool.run(cooler, max_attempts=1)
        await asyncio.sleep(FAST_TABLE[0] + 0.05)

        async def ok(r: Resource[str]) -> str:
            return r.value

        assert await pool.run(ok) == "v0"
        assert events == [
            ("r0", "healthy", "cooling_down"),
            ("r0", "cooling_down", "healthy"),
        ]

    async def test_m6_hook_exception_logged_and_swallowed(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A raising hook must not break the transition or the run loop."""

        def bad_hook(resource_id: str, old: str, new: str, seq: int) -> None:
            raise RuntimeError("hook bug")

        pool = Pool(
            resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=bad_hook
        )

        async def cooler(r: Resource[str]) -> str:
            # Long enough that snapshot()'s lazy expiry cannot flip the
            # resource back to healthy before the assertion on a slow runner.
            raise CooldownResource(cooldown_seconds=60.0, reason="busy")

        with caplog.at_level(logging.ERROR, logger="rotapool.pool"):
            with pytest.raises(PoolExhausted):
                await pool.run(cooler)
        assert any(
            "on_state_change callback failed" in record.getMessage()
            for record in caplog.records
        )
        # The transition itself still happened.
        assert pool.snapshot()["r0"]["status"] == "cooling_down"

    def test_m7_non_callable_hook_rejected(self) -> None:
        """on_state_change that is not callable → TypeError at construction."""
        with pytest.raises(TypeError, match="on_state_change must be callable"):
            Pool(
                resources=_res(1),
                on_state_change="not-callable",  # type: ignore[arg-type]
            )

    async def test_m8_membership_and_success_do_not_fire(self, ops: Ops) -> None:
        """add()/remove() are membership, not status transitions, and a
        successful usage (cooldown-state reset) fires nothing either."""
        events, hook = self._recorder()
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)

        assert await pool.run(ops.identity()) == "v0"
        await pool.add("r1", "v1")
        assert await pool.run(ops.identity()) == "v1"
        await pool.remove("r1")

        assert events == []

    async def test_m9_hook_runs_outside_the_pool_lock(self) -> None:
        """SPEC OBS-04: the hook must not hold the pool lock."""
        seen_locked: list[bool] = []

        def hook(resource_id: str, old: str, new: str, seq: int) -> None:
            seen_locked.append(pool._lock.locked())  # noqa: SLF001

        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)

        async def cooler(_: Resource[str]) -> str:
            raise CooldownResource(reason="busy")

        with pytest.raises(PoolExhausted):
            await pool.run(cooler, max_attempts=1)
        assert seen_locked == [False]

    async def test_m10_hook_seq_is_monotonic(self) -> None:
        seqs: list[int] = []

        def hook(resource_id: str, old: str, new: str, seq: int) -> None:
            seqs.append(seq)

        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook)
        await pool.disable("r0")
        await pool.enable("r0")
        assert seqs == [1, 2]

    async def test_m11_three_arg_hook_is_deprecated(self) -> None:
        events: list[tuple[str, str, str]] = []

        def hook(resource_id: str, old: str, new: str) -> None:
            events.append((resource_id, old, new))

        with pytest.warns(DeprecationWarning, match="fourth seq"):
            pool = Pool(
                resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=hook
            )
            await pool.disable("r0")
        assert events == [("r0", "healthy", "disabled")]

    async def test_m12_uninspectable_hook_signature_assumes_legacy_arity(self) -> None:
        """A hook whose signature inspect cannot read (a C builtin here) is
        treated as the legacy 3-arg form instead of crashing the flush."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE, on_state_change=max)

        async def cooler(r: Resource[str]) -> str:
            raise CooldownResource(reason="busy")

        with pytest.warns(DeprecationWarning, match="fourth seq"):
            with pytest.raises(PoolExhausted):
                await pool.run(cooler, max_attempts=1)

        assert pool._hook_nparams == 3  # noqa: SLF001

    async def test_k5_snapshot_survives_concurrent_add(self) -> None:
        """snapshot() from another thread is safe while add() grows the pool.

        Regression test: snapshot used to iterate the live resource dict, so a
        cross-thread metrics poll could hit "dictionary changed size during
        iteration" while the event loop was adding resources.
        """
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        stop = threading.Event()
        failures: list[str] = []
        polls = 0

        def poll() -> None:
            nonlocal polls
            while not stop.is_set():
                try:
                    pool.snapshot()
                    polls += 1
                except RuntimeError as e:  # pragma: no cover
                    failures.append(str(e))

        poller = threading.Thread(target=poll)
        poller.start()
        try:
            for i in range(50):
                await pool.add(f"x{i}", f"v{i}")
        finally:
            stop.set()
            poller.join()

        assert not failures
        assert polls > 0
        assert len(pool.snapshot()) == 51


# ===================================================================
# Group N — stats()
# ===================================================================


class TestStats:
    def test_n1_schema_and_prometheus_ready_gauges(self) -> None:
        """stats() types, stable by_status keys, one-hot status, +Inf cap."""
        pool = Pool(resources=_res(2, max_in_flight=4), cooldown_table=FAST_TABLE)
        s = pool.stats()
        assert isinstance(s, PoolStats)
        assert set(s.by_status) == set(RESOURCE_STATUSES)
        assert s.by_status["healthy"] == 2
        assert s.by_status["cooling_down"] == 0
        assert s.by_status["disabled"] == 0
        assert s.in_flight == 0
        assert s.eligible == 2
        assert s.saturated == 0
        assert s.attempts == s.successes == s.cooldowns == s.disables == 0
        assert s.sibling_cancels == 0
        assert s.retries == 0
        assert s.runs_ok == s.runs_exhausted == s.runs_error == s.runs_cancelled == 0

        rs = s.resources["r0"]
        assert isinstance(rs, ResourceStats)
        assert rs.status == "healthy"
        assert rs.in_flight == 0
        assert rs.max_in_flight == 4
        assert rs.max_in_flight_gauge == 4.0
        assert rs.consecutive_cooldown == 0
        assert rs.cooldown_seconds_remaining == 0.0
        assert rs.acquires == rs.successes == rs.cooldowns == rs.disables == 0
        assert rs.sibling_cancels == 0
        assert rs.eligible is True
        assert rs.saturated is False
        assert rs.status_one_hot() == {
            "healthy": 1,
            "cooling_down": 0,
            "disabled": 0,
        }
        assert not hasattr(rs, "last_acquired_at")

        unlimited = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        cap = unlimited.stats().resources["r0"].max_in_flight_gauge
        assert cap == float("inf")

    async def test_n2_gauges_match_snapshot(self) -> None:
        """stats() resource gauges agree with snapshot(), minus last_acquired_at."""
        pool = Pool(resources=_res(1, max_in_flight=2), cooldown_table=FAST_TABLE)

        async def cool(_: Resource[str]) -> None:
            raise CooldownResource(reason="hot")

        with pytest.raises(PoolExhausted):
            await pool.run(cool, max_attempts=1)

        snap = pool.snapshot()["r0"]
        rs = pool.stats().resources["r0"]
        assert rs.status == snap["status"] == "cooling_down"
        assert rs.in_flight == snap["in_flight"]
        assert rs.max_in_flight == snap["max_in_flight"]
        assert rs.consecutive_cooldown == snap["consecutive_cooldown"]
        assert rs.cooldown_seconds_remaining > 0
        assert snap["cooldown_seconds_remaining"] > 0

    async def test_n3_expired_cooldown_reports_healthy(self) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def cool(_: Resource[str]) -> None:
            raise CooldownResource(reason="hot")

        with pytest.raises(PoolExhausted):
            await pool.run(cool, max_attempts=1)
        await asyncio.sleep(FAST_TABLE[0] + 0.05)

        s = pool.stats()
        assert s.resources["r0"].status == "healthy"
        assert s.resources["r0"].cooldown_seconds_remaining == 0.0
        assert s.by_status["healthy"] == 1
        assert s.by_status["cooling_down"] == 0
        assert s.eligible == 1

    async def test_n4_eligible_and_saturated(self) -> None:
        pool = Pool(
            resources=_res(1, max_in_flight=1),
            cooldown_table=FAST_TABLE,
        )
        release = asyncio.Event()

        async def hold(r: Resource[str]) -> str:
            await release.wait()
            return r.value

        task = asyncio.create_task(pool.run(hold))
        await asyncio.sleep(0.05)
        try:
            s = pool.stats()
            assert s.in_flight == 1
            assert s.saturated == 1
            assert s.eligible == 0
            assert s.resources["r0"].saturated is True
            assert s.resources["r0"].eligible is False
        finally:
            release.set()
            assert await task == "v0"

        s = pool.stats()
        assert s.in_flight == 0
        assert s.saturated == 0
        assert s.eligible == 1

    async def test_n5_run_ok_increments(self, ops: Ops) -> None:
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)
        assert await pool.run(ops.identity()) == "v0"
        s = pool.stats()
        assert s.runs_ok == 1
        assert s.runs_exhausted == s.runs_error == s.runs_cancelled == 0
        assert s.attempts == 1
        assert s.successes == 1
        assert s.resources["r0"].acquires == 1
        assert s.resources["r0"].successes == 1
        assert s.resources["r1"].acquires == 0

    async def test_n6_exhausted_and_cooldown_counters(self) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def cool(_: Resource[str]) -> None:
            raise CooldownResource(reason="hot")

        with pytest.raises(PoolExhausted):
            await pool.run(cool, max_attempts=1)

        s = pool.stats()
        assert s.runs_exhausted == 1
        assert s.runs_ok == 0
        assert s.attempts == 1
        assert s.cooldowns == 1
        assert s.successes == 0
        assert s.resources["r0"].cooldowns == 1
        assert s.resources["r0"].acquires == 1
        assert s.by_status["cooling_down"] == 1
        assert s.eligible == 0

    async def test_n7_business_error_is_runs_error_and_success(self) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def boom(_: Resource[str]) -> None:
            raise RuntimeError("business")

        with pytest.raises(RuntimeError, match="business"):
            await pool.run(boom)

        s = pool.stats()
        assert s.runs_error == 1
        assert s.runs_ok == s.runs_exhausted == 0
        assert s.successes == 1
        assert s.resources["r0"].successes == 1
        assert s.cooldowns == 0

    async def test_n8_outer_cancel_is_runs_cancelled(self) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        task = asyncio.create_task(pool.run(_never))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        s = pool.stats()
        assert s.runs_cancelled == 1
        assert s.runs_ok == s.runs_exhausted == s.runs_error == 0
        assert s.attempts == 1
        assert s.successes == 0

    async def test_n9_escalation_counts_each_cooldown(self) -> None:
        """cooling_down -> cooling_down is still a cooldown event."""
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        older_release = asyncio.Event()
        younger_release = asyncio.Event()

        async def older(_: Resource[str]) -> str:
            await older_release.wait()
            raise CooldownResource(reason="older")

        async def younger(_: Resource[str]) -> str:
            await younger_release.wait()
            raise CooldownResource(reason="younger")

        older_task = asyncio.create_task(pool.run(older, max_attempts=1))
        await asyncio.sleep(0.02)
        younger_task = asyncio.create_task(pool.run(younger, max_attempts=1))
        await asyncio.sleep(0.02)
        younger_release.set()
        await asyncio.sleep(0.02)
        older_release.set()
        with pytest.raises(PoolExhausted):
            await younger_task
        with pytest.raises(PoolExhausted):
            await older_task

        s = pool.stats()
        assert s.cooldowns == 2
        assert s.resources["r0"].cooldowns == 2
        assert s.runs_exhausted == 2

    async def test_n10_disable_signal_and_admin_idempotent(self) -> None:
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)

        async def breaker(_: Resource[str]) -> None:
            raise DisableResource(reason="dead")

        with pytest.raises(PoolExhausted):
            await pool.run(breaker, max_attempts=1)
        await pool.disable("r1")
        await pool.disable("r0")  # already disabled
        await pool.disable("r1")  # already disabled

        s = pool.stats()
        assert s.disables == 2
        assert s.resources["r0"].disables == 1
        assert s.resources["r1"].disables == 1
        assert s.by_status["disabled"] == 2
        assert s.eligible == 0

    async def test_n11_sibling_cancels(self) -> None:
        pool = Pool(resources=_res(1), max_attempts=3, cooldown_table=FAST_TABLE)
        oldest_started = asyncio.Event()
        middle_started = asyncio.Event()

        async def oldest(_: Resource[str]) -> str:
            oldest_started.set()
            await middle_started.wait()
            await asyncio.sleep(0.2)
            return "oldest-ok"

        async def middle(_: Resource[str]) -> None:
            middle_started.set()
            await asyncio.sleep(0.03)
            raise CooldownResource(cooldown_seconds=10.0, reason="hot")

        async def youngest(_: Resource[str]) -> str:
            try:
                await asyncio.sleep(1.0)
                return "youngest-ok"
            except asyncio.CancelledError:
                raise

        oldest_task = asyncio.create_task(pool.run(oldest))
        await oldest_started.wait()
        middle_task = asyncio.create_task(pool.run(middle))
        await middle_started.wait()
        youngest_task = asyncio.create_task(pool.run(youngest))
        await asyncio.sleep(0.01)

        assert await oldest_task == "oldest-ok"
        with pytest.raises((PoolExhausted, asyncio.CancelledError)):
            await middle_task
        with pytest.raises((PoolExhausted, asyncio.CancelledError)):
            await youngest_task

        s = pool.stats()
        assert s.sibling_cancels == 1
        assert s.resources["r0"].sibling_cancels == 1
        assert s.cooldowns == 1

    async def test_n15_disable_sibling_cancels(self) -> None:
        pool = Pool(resources=_res(1), max_attempts=3, cooldown_table=FAST_TABLE)
        oldest_started = asyncio.Event()
        middle_started = asyncio.Event()

        async def oldest(_: Resource[str]) -> str:
            oldest_started.set()
            await middle_started.wait()
            await asyncio.sleep(0.2)
            return "oldest-ok"

        async def middle(_: Resource[str]) -> None:
            middle_started.set()
            await asyncio.sleep(0.03)
            raise DisableResource(reason="dead")

        async def youngest(_: Resource[str]) -> str:
            await asyncio.sleep(1.0)
            return "youngest-ok"

        oldest_task = asyncio.create_task(pool.run(oldest))
        await oldest_started.wait()
        middle_task = asyncio.create_task(pool.run(middle))
        await middle_started.wait()
        youngest_task = asyncio.create_task(pool.run(youngest))
        await asyncio.sleep(0.01)

        assert await oldest_task == "oldest-ok"
        with pytest.raises((PoolExhausted, asyncio.CancelledError)):
            await middle_task
        with pytest.raises((PoolExhausted, asyncio.CancelledError)):
            await youngest_task

        s = pool.stats()
        assert s.sibling_cancels == 1
        assert s.resources["r0"].sibling_cancels == 1
        assert s.disables == 1

    async def test_n12_remove_drops_resource_keeps_pool_counters(self) -> None:
        pool = Pool(resources=_res(2), cooldown_table=FAST_TABLE)

        async def cool(_: Resource[str]) -> None:
            raise CooldownResource(reason="hot")

        with pytest.raises(PoolExhausted):
            await pool.run(cool, max_attempts=1)
        assert pool.stats().cooldowns == 1
        assert "r0" in pool.stats().resources

        await pool.remove("r0")
        s = pool.stats()
        assert "r0" not in s.resources
        assert s.cooldowns == 1  # lifetime, not rebuilt from membership
        assert s.attempts == 1
        assert s.runs_exhausted == 1
        assert set(s.resources) == {"r1"}
        assert s.by_status["healthy"] == 1

        await pool.add("r0", "v0-new")
        rs = pool.stats().resources["r0"]
        assert rs.acquires == 0
        assert rs.cooldowns == 0
        assert pool.stats().cooldowns == 1

    async def test_n13_validation_error_does_not_count(self) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)

        async def ok(r: Resource[str]) -> str:
            return r.value

        with pytest.raises(ValueError):
            await pool.run(ok, max_attempts=0)
        s = pool.stats()
        assert s.runs_ok == s.runs_error == s.runs_exhausted == 0
        assert s.attempts == 0

    async def test_n14_stats_survives_concurrent_add(self) -> None:
        pool = Pool(resources=_res(1), cooldown_table=FAST_TABLE)
        stop = threading.Event()
        failures: list[str] = []
        polls = 0

        def poll() -> None:
            nonlocal polls
            while not stop.is_set():
                try:
                    pool.stats()
                    polls += 1
                except RuntimeError as e:  # pragma: no cover
                    failures.append(str(e))

        poller = threading.Thread(target=poll)
        poller.start()
        try:
            for i in range(50):
                await pool.add(f"x{i}", f"v{i}")
        finally:
            stop.set()
            poller.join()

        assert not failures
        assert polls > 0
        assert len(pool.stats().resources) == 51

    def test_n16_agent_notes_cover_stats_and_real_members(self) -> None:
        """Agents inspecting Pool / PoolStats / ResourceStats are told to
        scrape stats(), not construct the dataclasses or poll snapshot()."""
        pool_notes = Pool.__agent_notes__()
        assert "stats()" in pool_notes
        assert "PoolCollector" in pool_notes
        assert "rotapool.prometheus" in pool_notes
        assert "snapshot()" in pool_notes
        assert "last_acquired_at" in pool_notes

        known = {
            "run",
            "use",
            "add",
            "enable",
            "disable",
            "remove",
            "snapshot",
            "stats",
            "status_one_hot",  # ResourceStats
        }
        for name in re.findall(r"`(\w+)\(\)`", pool_notes):
            if name in known:
                if name == "status_one_hot":
                    assert hasattr(ResourceStats, name)
                else:
                    assert hasattr(Pool, name), name

        stats_notes = PoolStats.__agent_notes__()
        assert "Do not construct" in stats_notes
        assert "pool.stats()" in stats_notes

        rs_notes = ResourceStats.__agent_notes__()
        assert "Do not construct" in rs_notes
        assert "status_one_hot()" in rs_notes
        assert "max_in_flight_gauge" in rs_notes


@pytest.mark.parametrize("signal", [None, CooldownResource, DisableResource])
async def test_draining_usage_cannot_affect_replacement(
    ops: Ops, signal: type[Exception] | None
) -> None:
    pool = Pool(_res(1))
    started, finish = asyncio.Event(), asyncio.Event()

    async def draining(r: Resource[str]) -> str:
        started.set()
        await finish.wait()
        if signal:
            raise signal()
        return r.value

    old = asyncio.create_task(pool.run(ops.op(draining)))
    await started.wait()
    await pool.remove("r0")
    await pool.add("r0", "replacement")
    started.clear()
    release = asyncio.Event()

    async def replacement(r: Resource[str]) -> str:
        started.set()
        await release.wait()
        return r.value

    new = asyncio.create_task(pool.run(ops.op(replacement)))
    await started.wait()
    finish.set()
    try:
        if signal:
            with pytest.raises(PoolExhausted):
                await old
        else:
            assert await old == "v0"
    finally:
        release.set()
        result = await asyncio.gather(new, return_exceptions=True)
    assert result == ["replacement"]
    stats = pool.stats().resources["r0"]
    assert stats.status == "healthy"
    assert stats.successes == 1
    assert stats.sibling_cancels == 0


async def test_retry_backoff_frees_capacity(ops: Ops) -> None:
    pool = Pool([Resource("r0", "v0", max_in_flight=1)])
    paused, resume = asyncio.Event(), asyncio.Event()

    async def backoff(delay: float) -> None:
        paused.set()
        await resume.wait()

    async def transient(r: Resource[str]) -> str:
        if not paused.is_set():
            raise RetryOperation()
        return r.value

    pool._sleep = backoff  # noqa: SLF001
    retry = asyncio.create_task(pool.run(ops.op(transient), wait_for_cooldown=True))
    await paused.wait()
    try:
        assert pool.snapshot()["r0"]["in_flight"] == 0
        assert await pool.run(ops.identity()) == "v0"
    finally:
        resume.set()
        assert await retry == "v0"


async def test_retired_siblings_keep_the_original_disable_signal() -> None:
    pool = Pool(_res(1))
    started, release = asyncio.Event(), asyncio.Event()

    async def older(_: Resource[str]) -> str:
        started.set()
        await release.wait()
        raise DisableResource()

    async def younger(_: Resource[str]) -> str:
        started.set()
        await asyncio.Event().wait()
        return "unreachable"

    async with asyncio.timeout(3):
        first = asyncio.create_task(pool.run(older))
        await started.wait()
        started.clear()
        second = asyncio.create_task(pool.run(younger))
        await started.wait()
        await pool.remove("r0")
        await pool.add("r0", "replacement")
        release.set()
        with pytest.raises(PoolExhausted, match="DisableResource"):
            await first
        with pytest.raises(PoolExhausted, match="DisableResource"):
            await second
    assert pool.stats().resources["r0"].sibling_cancels == 0
