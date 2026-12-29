# SPDX-License-Identifier: LicenseRef-MITNC-1.0

"""Overlapping cooldowns, cancellations and shared resource capacity."""

from __future__ import annotations

import asyncio
import pickle
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest

from rotapool import CooldownResource, DisableResource, Pool, PoolExhausted, Resource

from .operations import Ops


async def cool(pool: Pool[str], ops: Ops, duration: float) -> None:
    with pytest.raises(PoolExhausted):
        await pool.run(ops.raising(lambda: CooldownResource(duration)), max_attempts=1)


@asynccontextmanager
async def in_flight(pool: Pool[str], ops: Ops) -> AsyncIterator[None]:
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold(resource: Resource[str]) -> None:
        started.set()
        await release.wait()

    task = asyncio.create_task(pool.run(ops.op(hold)))
    try:
        await asyncio.wait_for(started.wait(), 1)
        yield
    finally:
        release.set()
        await task


async def test_cooldown_wake_cannot_start_work_at_deadline(
    ops: Ops,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = Pool([Resource("a", "A")])
    now = 0.0
    calls = []

    async def advance(delay: float) -> None:
        nonlocal now
        now += delay

    async def record(resource: Resource[str]) -> None:
        calls.append(now)

    pool._now = lambda: now
    pool._sleep = advance
    monkeypatch.setattr("rotapool.pool.random.uniform", lambda low, high: high)
    await cool(pool, ops, 1)
    with pytest.raises(PoolExhausted, match="deadline exceeded"):
        await pool.run(
            ops.op(record), wait_for_cooldown=True, retry_delay=1, deadline=1.5
        )
    assert calls == []
    assert pool.stats().attempts == 1  # Only the initial rate limit.
    assert pool.stats().in_flight == 0


async def test_second_waiter_cannot_erase_first_waiters_wakeup(ops: Ops) -> None:
    pool = Pool(
        [Resource("a", "A", max_in_flight=1), Resource("b", "B")],
        max_attempts=1,
        strategy="primary_backup",
    )
    now = 0.0
    advance = asyncio.Event()

    async def sleep(delay: float) -> None:
        if delay > 1:
            await asyncio.Event().wait()  # The original 60s timer never fires.
        await advance.wait()

    pool._now = lambda: now
    pool._sleep = sleep

    # A manually resolved Future lets us queue the signal precisely between
    # the two waiters, regardless of how their operation bodies are driven.
    busy: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    initial = asyncio.create_task(pool.run(lambda r: busy))
    await asyncio.sleep(0)
    await cool(pool, ops, 60)

    def launch() -> asyncio.Task[str]:
        return asyncio.create_task(
            pool.run(ops.identity(), wait_for_cooldown=True, retry_delay=0)
        )

    first = launch()
    busy.set_exception(CooldownResource(1))
    second = launch()
    try:
        with pytest.raises(PoolExhausted):
            await initial
        # Leave the slot free for the first waiter after the second has
        # registered. Only the original notification can update its timer.
        second.cancel()
        with pytest.raises(asyncio.CancelledError):
            await second
        now = 1
        advance.set()
        assert await asyncio.wait_for(first, 1) == "A"
    finally:
        for task in (first, second):
            task.cancel()
        await asyncio.gather(first, second, return_exceptions=True)


async def test_independent_cancellation_is_never_retried(ops: Ops) -> None:
    pool = Pool([Resource("a", "A"), Resource("b", "B")], strategy="primary_backup")
    failed: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    release = asyncio.Event()
    calls = []

    async def send(resource: Resource[str]) -> str:
        calls.append(resource.resource_id)
        if resource.resource_id == "b":
            return "unexpected replay"
        # Queue the disable before run() resumes from the cancelled operation.
        failed.set_exception(DisableResource())
        if ops.shape == "awaitable":
            # This body runs inline, so wait for the sibling signal explicitly.
            await release.wait()
        raise asyncio.CancelledError("operation stopped")

    async with asyncio.timeout(2):
        older = asyncio.create_task(pool.run(lambda r: failed, max_attempts=1))
        younger = asyncio.create_task(pool.run(ops.op(send), retry_delay=0))
        with pytest.raises(PoolExhausted):
            await older
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await younger
    assert calls == ["a"]
    assert pool.stats().sibling_cancels == 0
    assert pool.stats().resources["a"].sibling_cancels == 0
    assert pool.stats().runs_cancelled == 1


@pytest.mark.parametrize("handle", ["already_cancelling_task", "refused"])
async def test_sibling_cannot_claim_an_unavailable_handle(
    ops: Ops, handle: str
) -> None:
    """All three signalling operations encounter the same two handle states."""
    pool = Pool([Resource("a", "A"), Resource("b", "B")], strategy="primary_backup")
    started = asyncio.Event()

    class RefusingFuture(asyncio.Future[str]):
        def cancel(self, msg=None) -> bool:
            return False

    independent: asyncio.Future[str]
    if handle == "refused":
        independent = RefusingFuture()
    else:
        independent = asyncio.create_task(asyncio.sleep(60, result="too late"))

    async def trigger(resource: Resource[str]) -> None:
        await started.wait()
        if handle == "already_cancelling_task":
            independent.cancel()
        raise DisableResource()

    def send(resource: Resource[str]) -> asyncio.Future[str]:
        assert resource.resource_id == "a", "unexpected replay"
        started.set()
        return independent

    async with asyncio.timeout(2):
        older = asyncio.create_task(pool.run(ops.op(trigger), max_attempts=1))
        younger = asyncio.create_task(pool.run(send, retry_delay=0))
        with pytest.raises(PoolExhausted):
            await older
        if handle == "refused":
            independent.set_exception(asyncio.CancelledError("operation stopped"))
        with pytest.raises(asyncio.CancelledError):
            await younger
    assert pool.stats().sibling_cancels == 0
    assert pool.stats().resources["a"].sibling_cancels == 0


async def test_pre_cooldown_success_cannot_complete_the_recovery_probe(
    ops: Ops,
) -> None:
    pool = Pool([Resource("a", "A", max_in_flight=4)], probe_on_recovery=True)
    async with in_flight(pool, ops):
        await cool(pool, ops, 0)
        # Observe expiry while the older operation is still draining.
        with pytest.raises(PoolExhausted):
            await pool.run(ops.identity())
    assert pool.stats().resources["a"].consecutive_cooldown == 1
    async with in_flight(pool, ops):  # First operation started after expiry.
        with pytest.raises(PoolExhausted):
            await pool.run(ops.identity())


async def test_probe_saturation_is_consistent_in_resource_and_pool_stats(
    ops: Ops,
) -> None:
    pool = Pool([Resource("a", "A", max_in_flight=4)], probe_on_recovery=True)
    await cool(pool, ops, 0)
    async with in_flight(pool, ops):
        stats = pool.stats()
        row = stats.resources["a"]
        assert (stats.eligible, stats.saturated) == (0, 1)
        assert (row.eligible, row.saturated) == (False, True)
        assert row.probing and row.effective_max_in_flight == 1
        assert row.max_in_flight == row.max_in_flight_gauge == 4
    recovered = pool.stats().resources["a"]
    assert recovered.eligible and not recovered.probing
    assert recovered.effective_max_in_flight == 4
    assert recovered.consecutive_cooldown == 0


async def test_expired_probe_limits_stats_before_first_acquisition(ops: Ops) -> None:
    pool = Pool([Resource("a", "A")], probe_on_recovery=True)
    async with in_flight(pool, ops):
        await cool(pool, ops, 0)
        stats = pool.stats()
        row = stats.resources["a"]
        assert row.status == "healthy"
        assert (stats.eligible, stats.saturated) == (0, 1)
        assert row.saturated and not row.eligible
        assert row.max_in_flight_gauge == float("inf")


async def test_shared_resource_honors_exclusivity_across_strategies(ops: Ops) -> None:
    resource = Resource("shared", "A", max_in_flight=1)
    primary = Pool([resource])
    fallback = Pool({"shared": resource}, strategy="primary_backup")
    async with in_flight(primary, ops):
        with pytest.raises(PoolExhausted):
            await fallback.run(ops.identity())
        assert fallback.stats().resources["shared"].saturated
        assert fallback.snapshot()["shared"]["in_flight"] == 1
        await primary.remove("shared")
        assert fallback.stats().saturated == 1
    assert fallback.stats().eligible == 1
    assert fallback.stats().attempts == 0
    assert await fallback.run(ops.identity()) == "A"


async def test_shared_resource_enable_wakes_another_pool(ops: Ops) -> None:
    shared = Resource("shared", "A")
    owner, peer = Pool([shared]), Pool([shared])
    await cool(owner, ops, 60)
    sleeping = asyncio.Event()

    async def park(delay: float) -> None:
        sleeping.set()
        await asyncio.sleep(delay)

    peer._sleep = park
    waiter = asyncio.create_task(peer.run(ops.identity(), wait_for_cooldown=True))
    await asyncio.wait_for(sleeping.wait(), timeout=1)
    await owner.enable("shared")
    assert await asyncio.wait_for(waiter, timeout=1) == "A"
    assert peer.stats().cooldowns == 0


async def test_waiters_release_subscriptions_on_cancellation_and_late_wake(
    ops: Ops,
) -> None:
    resource = Resource("a", "A")
    pool = Pool([resource])
    now = 0.0
    sleeping = asyncio.Queue[float]()

    async def park(delay: float) -> None:
        sleeping.put_nowait(delay)
        await asyncio.Event().wait()

    async def request() -> None:
        await pool.run(
            ops.identity(), wait_for_cooldown=True, deadline=10, retry_delay=0
        )

    pool._now = lambda: now
    pool._sleep = park
    await cool(pool, ops, 5)
    async with asyncio.timeout(2):
        first = asyncio.create_task(request())
        second = asyncio.create_task(request())
        assert await sleeping.get() == await sleeping.get() == 5
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        now = 11
        await pool.enable("a")
        with pytest.raises(PoolExhausted, match="deadline exceeded"):
            await second

    assert pool.stats().attempts == 1
    assert not resource._waiters
    assert pickle.loads(pickle.dumps(resource)) == resource
