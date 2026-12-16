"""Async testing utilities.

Provides polling helpers that replace ad-hoc ``asyncio.sleep`` calls
in tests with deterministic condition-based waiting, and bounded
cancellation cleanup that can never turn a test failure into a hang.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable
from typing import Any


async def wait_until(
    condition: Callable[[], Any],
    timeout: float = 5.0,
    interval: float = 0.05,
) -> bool:
    """Poll *condition* until it returns truthy or *timeout* expires.

    Supports both sync and async callables: if ``condition()`` returns a
    coroutine, it is awaited automatically.

    Returns ``True`` if the condition was met within *timeout*, ``False``
    otherwise.
    """
    deadline = time.monotonic() + timeout
    while True:
        result = condition()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(interval, remaining))


async def wait_for_native_send(
    send_seen: asyncio.Event,
    task: asyncio.Task[Any],
    *,
    timeout: float = 15.0,
) -> None:
    """Wait until *task*'s native send reaches the endpoint, failing fast.

    Returns as soon as *send_seen* is set — the send task may still be
    running, and its outcome remains the caller's to await. If *task*
    settles before the send is seen, its outcome surfaces immediately:
    an exception propagates unchanged, a cancellation or a completion
    without a send command raises an assertion that names what the task
    did. A bare ``send_seen.wait()`` timeout would instead mask the
    task's real failure behind an opaque timeout, and a guard equal to
    the session's fetch-round window would race the receive pump for the
    lock, so the default guard is generous and the timeout failure names
    the task state for diagnosis.

    The internal waiter is always cancelled and reaped: no pending task
    leaks past the call.
    """
    send_wait = asyncio.ensure_future(send_seen.wait())
    try:
        done, _pending = await asyncio.wait(
            (send_wait, task),
            timeout=timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if send_wait in done:
            return
        if task in done:
            if task.cancelled():
                raise AssertionError(
                    "native send task was cancelled before the endpoint "
                    "saw the send command"
                )
            exc = task.exception()
            if exc is not None:
                raise exc
            raise AssertionError(
                "native send task finished without the endpoint seeing a "
                f"send command: {task.result()!r}"
            )
        raise TimeoutError(
            f"neither send_seen ({send_seen!r}) nor the send task settled "
            f"within {timeout}s; task state: {task!r}"
        )
    finally:
        send_wait.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await send_wait


def _retrieve_task_result(task: asyncio.Future[Any]) -> None:
    """Retrieve a finished task's outcome so the loop logs no stray warning."""
    with contextlib.suppress(asyncio.CancelledError):
        task.exception()


async def bounded_cancel_and_reap(
    tasks: tuple[asyncio.Task[Any], ...],
    *,
    timeout: float = 0.2,
) -> list[asyncio.Task[Any]]:
    """Best-effort cancellation cleanup that can never turn a failure into a hang.

    Cancels every not-yet-done task, waits at most *timeout* for them to
    settle, and reaps finished tasks (including ones that completed before
    the call, and ones that finished with exceptions) so the event loop
    never reports "Task exception was never retrieved".

    Returns the tasks that were still pending after *timeout* — the caller
    decides whether that constitutes a failure.
    """
    if not tasks:
        return []
    done, active = await asyncio.wait(tasks, timeout=0)
    if done:
        await asyncio.gather(*done, return_exceptions=True)
    for task in active:
        task.cancel()
    if not active:
        return []

    settled, pending = await asyncio.wait(active, timeout=timeout)
    if settled:
        await asyncio.gather(*settled, return_exceptions=True)
    for task in pending:
        task.add_done_callback(_retrieve_task_result)
    return list(pending)
