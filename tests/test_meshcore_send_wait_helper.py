"""Unit tests for the native send wait helper.

The helper behind the local integration send waits must return as soon as
the endpoint has seen the send command, surface the send task's own
outcome when it settles first, and bound the wait with a guard that
names the task state instead of failing as an opaque timeout.
"""

from __future__ import annotations

import asyncio

import pytest
from medre_meshcore_tests.helpers.async_utils import (
    bounded_cancel_and_reap,
    wait_for_native_send,
)


async def test_wait_for_native_send_returns_once_send_seen_is_set() -> None:
    """send_seen settles the wait without waiting for the send task."""
    send_seen = asyncio.Event()
    send_seen.set()

    async def never_sends() -> str:
        await asyncio.sleep(30)
        return "delivered"

    task = asyncio.create_task(never_sends(), name="never-sends")
    try:
        await asyncio.wait_for(wait_for_native_send(send_seen, task), timeout=5)
        assert not task.done()
    finally:
        await bounded_cancel_and_reap((task,), timeout=1.0)


async def test_wait_for_native_send_ignores_task_outcome_after_send_seen() -> None:
    """Once the send is seen the helper returns; the caller owns the task."""
    send_seen = asyncio.Event()
    send_seen.set()

    async def failing_send() -> str:
        raise ValueError("native send failed")

    task = asyncio.create_task(failing_send(), name="failing-send")
    await wait_for_native_send(send_seen, task)
    assert task.done()
    with pytest.raises(ValueError, match="native send failed"):
        task.result()


async def test_wait_for_native_send_surfaces_task_exception_before_send() -> None:
    """A send task that dies before the send is seen fails the wait directly."""
    send_seen = asyncio.Event()

    async def failing_send() -> str:
        raise ValueError("native send failed")

    task = asyncio.create_task(failing_send(), name="failing-send")
    with pytest.raises(ValueError, match="native send failed"):
        await wait_for_native_send(send_seen, task)
    assert task.done()


async def test_wait_for_native_send_surfaces_task_result_before_send() -> None:
    """A send task that completes without a send command fails the wait."""
    send_seen = asyncio.Event()

    async def instant_send() -> str:
        return "delivered"

    task = asyncio.create_task(instant_send(), name="instant-send")
    with pytest.raises(AssertionError, match="delivered"):
        await wait_for_native_send(send_seen, task)
    assert task.done()


async def test_wait_for_native_send_reports_task_state_on_timeout() -> None:
    """Neither side settling fails with a guard naming the task state."""
    send_seen = asyncio.Event()

    async def stalled_send() -> str:
        await asyncio.sleep(30)
        return "delivered"

    task = asyncio.create_task(stalled_send(), name="stalled-send")
    try:
        with pytest.raises(TimeoutError, match="stalled-send"):
            await wait_for_native_send(send_seen, task, timeout=0.2)
        assert not task.done()
    finally:
        await bounded_cancel_and_reap((task,), timeout=1.0)
