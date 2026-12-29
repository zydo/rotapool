# SPDX-License-Identifier: LicenseRef-MITNC-1.0

"""Shared operation adapters for unit tests and conformance scenarios."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine, Generator
from typing import Any, Generic, ParamSpec, TypeVar

from rotapool import Resource

_T = TypeVar("_T")

# Strong-ref set so the body tasks driving futures are not GC'd before they resolve.
# `_spawn` registers a task here and removes it on completion.
_BG_TASKS: set[asyncio.Task[Any]] = set()


def _spawn(coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
    task = asyncio.create_task(coro)
    _BG_TASKS.add(task)
    task.add_done_callback(_BG_TASKS.discard)
    return task


class PlainAwaitable(Generic[_T]):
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
        except asyncio.CancelledError:
            fut.cancel()
        except Exception as exc:
            if not fut.done():
                fut.set_exception(exc)
        else:
            if not fut.done():
                fut.set_result(result)

    _spawn(_drive())
    return fut


Operation = Callable[[Resource[str]], Awaitable[_T]]
_P = ParamSpec("_P")


class Ops:
    """Builds operations of one shape (coroutine / awaitable / future) from a body."""

    def __init__(self, shape: str) -> None:
        self.shape = shape

    def op(
        self, body: Callable[_P, Coroutine[Any, Any, _T]]
    ) -> Callable[_P, Awaitable[_T]]:
        """Present one async operation body in each supported shape."""
        if self.shape == "coroutine":
            return body

        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> Awaitable[_T]:
            coro = body(*args, **kwargs)
            if self.shape == "awaitable":
                return PlainAwaitable(coro)
            return _coro_to_future(coro)

        return wrapped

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
