"""Tests for the startup BLE stack version diagnostics line.

Covers:
- ``_ble_stack_version_parts`` resolves meshcore, bleak and, on Linux,
  dbus-fast distribution versions.
- A missing distribution resolves to ``"not installed"`` instead of
  failing startup.
- ``MeshCoreAdapter.start()`` logs the versions line through the runtime
  context logger before session setup.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts.adapter import AdapterContext

from medre.adapters.meshcore.adapter import (
    MeshCoreAdapter,
    _ble_stack_version_parts,
)
from medre.config.adapters.meshcore import MeshCoreConfig

# -- Helpers ---------------------------------------------------------------


def _make_config(**overrides: object) -> MeshCoreConfig:
    defaults: dict = {"adapter_id": "mc-versions-test"}
    defaults.update(overrides)
    return MeshCoreConfig(**defaults)


def _make_ctx(adapter_id: str = "mc-versions-test") -> AdapterContext:
    return AdapterContext(
        adapter_id=adapter_id,
        publish_inbound=AsyncMock(),
        logger=logging.getLogger("test.meshcore-versions"),
        clock=lambda: datetime.now(timezone.utc),
        shutdown_event=asyncio.Event(),
    )


def _patch_versions(monkeypatch: pytest.MonkeyPatch, table: dict[str, str]) -> None:
    def fake_version(dist: str) -> str:
        if dist in table:
            return table[dist]
        raise PackageNotFoundError(dist)

    import importlib.metadata as metadata

    monkeypatch.setattr(metadata, "version", fake_version)
    # The resolved list is cached per process; each test must resolve
    # against its own table, so drop the cache the same way monkeypatch
    # restores everything else it touches.
    import medre.adapters.meshcore.adapter as adapter_module

    monkeypatch.setattr(adapter_module, "_BLE_STACK_VERSIONS_CACHE", None)


# -- Tests -----------------------------------------------------------------


def test_ble_stack_version_parts_names_pinned_sdk_and_ble_stack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The versions list resolves meshcore and bleak, and on Linux also
    dbus-fast, from installed distributions."""
    _patch_versions(
        monkeypatch, {"meshcore": "2.3.22", "bleak": "3.1.0", "dbus-fast": "5.2.0"}
    )
    parts = _ble_stack_version_parts()
    assert "meshcore=2.3.22" in parts
    assert "bleak=3.1.0" in parts
    if sys.platform.startswith("linux"):
        assert "dbus-fast=5.2.0" in parts
    else:
        assert all(not p.startswith("dbus-fast=") for p in parts)


def test_ble_stack_version_parts_survives_missing_distribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A distribution absent from the environment resolves to 'not
    installed' — the diagnostics line is never a startup gate."""
    _patch_versions(monkeypatch, {"meshcore": "2.3.22"})
    parts = _ble_stack_version_parts()
    assert "meshcore=2.3.22" in parts
    assert "bleak=not installed" in parts


async def test_start_logs_ble_stack_versions_line(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Adapter startup logs the resolved versions through the context
    logger so field logs identify the floating BLE stack."""
    _patch_versions(monkeypatch, {"meshcore": "9.9.9-test", "bleak": "8.8.8-test"})
    adapter = MeshCoreAdapter(_make_config(connection_type="fake"))
    with caplog.at_level(logging.INFO, logger="test.meshcore-versions"):
        await adapter.start(_make_ctx())
        await adapter.stop()
    records = [r for r in caplog.records if "BLE stack versions:" in r.getMessage()]
    assert len(records) == 1
    message = records[0].getMessage()
    assert "mc-versions-test" in message
    assert "meshcore=9.9.9-test" in message
    assert "bleak=8.8.8-test" in message


def test_missing_metadata_tool_keeps_parts_resolvable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Any failure resolving a distribution still yields a list, so the
    startup line renders instead of raising."""
    import importlib.metadata as metadata

    import medre.adapters.meshcore.adapter as adapter_module

    def broken_version(dist: str) -> str:
        raise RuntimeError("metadata backend unavailable")

    monkeypatch.setattr(metadata, "version", broken_version)
    monkeypatch.setattr(adapter_module, "_BLE_STACK_VERSIONS_CACHE", None)
    parts = _ble_stack_version_parts()
    assert parts
    assert all(p.endswith("=not installed") for p in parts)
