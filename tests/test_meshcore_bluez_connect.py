"""Exercise the MeshCore SDK and Bleak against a simulated BlueZ disconnect."""

import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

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

    # BlueZ marks the device as gone while the Connect call is in flight and
    # rejects the Connect with the abort error; the SDK's serialized
    # retirement closes the bus on its own while bleak retries once, and the
    # removed device answers that retry with UnknownObject. The attempt must
    # surface a clean transient failure instead of leaking a stale-manager
    # AttributeError from a bus released under the running connect.
    connects = 0

    async def first_call(message: Message) -> Message:
        nonlocal connects
        if message.member == "Connect":
            connects += 1
            if connects == 1:
                on_connected = manager.add_device_watcher.call_args.args[1]
                on_connected(False)
                return Message(
                    message_type=MessageType.ERROR,
                    error_name="org.bluez.Error.Failed",
                    reply_serial=1,
                    signature="s",
                    body=["le-connection-abort-by-local"],
                )
            return Message(
                message_type=MessageType.ERROR,
                error_name="org.freedesktop.DBus.Error.UnknownObject",
                reply_serial=1,
                signature="s",
                body=[],
            )
        if message.member == "Disconnect":
            return Message(message_type=MessageType.METHOD_RETURN, reply_serial=1)
        raise AssertionError(f"unexpected D-Bus call: {message.member}")

    first_bus = Mock()
    first_bus.connect = AsyncMock()
    first_bus.disconnect = Mock()
    first_bus.call = AsyncMock(side_effect=first_call)
    first_bus.wait_for_disconnect = AsyncMock()
    monkeypatch.setattr(bluez, "MessageBus", Mock(return_value=first_bus))

    connected = object()
    attempts: list[dict[str, object]] = []
    failures: list[Exception] = []
    real_factory = MeshCore.create_ble

    async def create_ble(**kwargs):
        attempts.append(kwargs)
        if failures:
            return connected
        try:
            return await real_factory(**kwargs)
        except Exception as exc:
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
        assert attempts == [
            {"address": address, "device": device, "auto_reconnect": False}
        ]
    else:
        result = await session._create_ble_with_retries(module, address, device)
        assert result is connected
        session._disconnect_stale_ble_client.assert_awaited_once_with(address)
        session._find_ble_device.assert_awaited_once_with(address)
        assert attempts == [
            {"address": address, "device": device, "auto_reconnect": False},
            {"address": address, "device": rescanned_device, "auto_reconnect": False},
        ]
