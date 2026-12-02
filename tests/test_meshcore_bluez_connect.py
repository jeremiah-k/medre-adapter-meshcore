"""Exercise the MeshCore SDK and Bleak against a simulated BlueZ disconnect."""

import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from medre.adapters.meshcore.errors import MeshCoreConnectionError
from medre.adapters.meshcore.session import MeshCoreSession
from medre.config.adapters.meshcore import MeshCoreConfig

pytestmark = [
    pytest.mark.meshcore_sdk,
    pytest.mark.skipif(sys.platform != "linux", reason="Bleak BlueZ backend"),
]


@pytest.mark.parametrize("reconnecting", [False, True])
@pytest.mark.timeout(15)
async def test_disconnect_during_bluez_connect_is_transient(
    monkeypatch: pytest.MonkeyPatch,
    reconnecting: bool,
) -> None:
    from bleak.backends.bluezdbus import client as bluez
    from bleak.backends.device import BLEDevice
    from dbus_fast import Message, MessageType
    from meshcore import MeshCore

    if not hasattr(bluez.BleakClientBlueZDBus, "_release_bus"):
        pytest.skip("BlueZ backend does not release its bus asynchronously")

    address = "AA:BB:CC:DD:EE:FF"
    device = BLEDevice(address, "MeshCore", {"path": "/org/bluez/hci0/dev_AA"})
    session = MeshCoreSession(
        MeshCoreConfig(adapter_id="radio", connection_type="ble", ble_address=address),
        "radio",
    )
    session._diag.reconnecting = reconnecting
    rescanned_device = BLEDevice(address, "MeshCore", device.details)
    manager = Mock()
    manager.is_connected.return_value = False
    monkeypatch.setattr(
        bluez, "get_global_bluez_manager", AsyncMock(return_value=manager)
    )
    monkeypatch.setattr(bluez.BlueZFeatures, "checked_bluez_version", True)
    monkeypatch.setattr(bluez.BlueZFeatures, "supported_version", True)
    monkeypatch.setattr(bluez, "get_dbus_authenticator", Mock())
    monkeypatch.setattr(session, "_disconnect_stale_ble_client", AsyncMock())
    monkeypatch.setattr(
        session, "_find_ble_device", AsyncMock(return_value=rescanned_device)
    )

    # The dropped client's release starts on the first bus and finishes after
    # the backend has installed its replacement bus for the internal retry.
    releasing = asyncio.Event()
    replacement_created = asyncio.Event()
    release_finished = asyncio.Event()

    async def first_call(message: Message) -> Message:
        if message.member == "Connect":
            on_connected = manager.add_device_watcher.call_args.args[1]
            on_connected(False)
            return Message(
                message_type=MessageType.ERROR,
                error_name="org.bluez.Error.Failed",
                reply_serial=1,
                signature="s",
                body=["le-connection-abort-by-local"],
            )
        assert message.member == "Disconnect"
        await releasing.wait()
        raise EOFError

    async def wait_for_first_bus_close() -> None:
        releasing.set()
        await replacement_created.wait()
        release_finished.set()

    async def connect_replacement_bus() -> None:
        replacement_created.set()
        await release_finished.wait()

    first_bus = Mock()
    first_bus.connect = AsyncMock()
    first_bus.call = AsyncMock(side_effect=first_call)
    first_bus.wait_for_disconnect = AsyncMock(side_effect=wait_for_first_bus_close)
    replacement_bus = Mock()
    replacement_bus.connect = AsyncMock(side_effect=connect_replacement_bus)
    monkeypatch.setattr(
        bluez, "MessageBus", Mock(side_effect=[first_bus, replacement_bus])
    )

    connected = object()
    failures = []
    real_factory = MeshCore.create_ble

    async def create_ble(**kwargs):
        if failures:
            return connected
        try:
            return await real_factory(**kwargs)
        except AttributeError as exc:
            failures.append(exc)
            raise

    factory = AsyncMock(side_effect=create_ble)
    module = SimpleNamespace(MeshCore=SimpleNamespace(create_ble=factory))
    if reconnecting:
        with pytest.raises(MeshCoreConnectionError) as failure:
            await session._create_ble_with_retries(module, address, device)
        assert failure.value.transient
        assert failure.value.__cause__ is failures[0]
        session._disconnect_stale_ble_client.assert_not_awaited()
        session._find_ble_device.assert_not_awaited()
        factory.assert_awaited_once_with(
            address=address, device=device, auto_reconnect=False
        )
    else:
        result = await session._create_ble_with_retries(module, address, device)
        assert result is connected
        session._disconnect_stale_ble_client.assert_awaited_once_with(address)
        session._find_ble_device.assert_awaited_once_with(address)
        assert factory.await_args_list == [
            call(address=address, device=device, auto_reconnect=False),
            call(address=address, device=rescanned_device, auto_reconnect=False),
        ]

    assert len(failures) == 1
    assert failures[0].name == "call"
    assert failures[0].obj is None
