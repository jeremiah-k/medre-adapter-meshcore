"""Firmware-added sender names cannot silently truncate delivered text."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from medre.adapters.meshcore.adapter import MeshCoreAdapter
from medre.adapters.meshcore.errors import MeshCoreSendError
from medre.adapters.meshcore.limits import group_text_budget
from medre.adapters.meshcore.session import MeshCoreSession
from medre.config.adapters.meshcore import MeshCoreConfig


@pytest.mark.parametrize(
    "name,expected", [(None, 127), ("", 158), ("MEDRE-MC-A", 148), ("é" * 15, 128)]
)
def test_group_budget_counts_utf8_firmware_prefix(name, expected):
    assert group_text_budget(512, name) == expected
    assert group_text_budget(10, name) == 10


async def test_current_device_name_controls_planning_budget():
    config = MeshCoreConfig(adapter_id="mc", message_delay_seconds=0)
    adapter = MeshCoreAdapter(config)
    assert adapter._capabilities.max_text_bytes == 127
    session = MeshCoreSession(config, adapter_id="mc")
    adapter._session = session
    session._capture_self_info({"name": "MEDRE-MC-A"})
    assert adapter._capabilities.max_text_bytes == 148
    session._capture_self_info({"name": "X" * 31})
    assert adapter._capabilities.max_text_bytes == 127


def test_diagnostics_exposes_effective_budget_across_handshake():
    """Operators see the conservative and negotiated budget at every boundary."""
    config = MeshCoreConfig(adapter_id="mc", message_delay_seconds=0)
    adapter = MeshCoreAdapter(config)
    assert adapter.diagnostics()["effective_max_text_bytes"] == 127
    assert adapter.diagnostics()["session"]["effective_max_text_bytes"] == 127
    session = MeshCoreSession(config, adapter_id="mc")
    adapter._session = session
    assert session.diagnostics()["effective_max_text_bytes"] == 127
    session._capture_self_info({"name": "MEDRE-MC-A"})
    assert session.diagnostics()["effective_max_text_bytes"] == 148
    assert adapter.diagnostics()["effective_max_text_bytes"] == 148
    assert adapter.diagnostics()["session"]["effective_max_text_bytes"] == 148


def test_payload_budget_notification_only_on_effective_change_and_contains_errors():
    """Budget changes notify once; observer failures cannot break self-info."""
    calls: list[int] = []
    session = MeshCoreSession(
        MeshCoreConfig(adapter_id="mc", message_delay_seconds=0),
        adapter_id="mc",
        on_self_info_change=lambda: calls.append(1),
    )
    session._capture_self_info({"name": "X" * 31})
    assert calls == []
    session._capture_self_info({"name": "MEDRE-MC-A"})
    assert calls == [1]
    session._capture_self_info({"name": "MEDRE-MC-A", "public_key": "aa" * 16})
    assert calls == [1]
    session._capture_self_info({"name": "Y"})
    assert calls == [1, 1]

    failing = MeshCoreSession(
        MeshCoreConfig(adapter_id="mc", message_delay_seconds=0),
        adapter_id="mc",
        on_self_info_change=lambda: (_ for _ in ()).throw(RuntimeError("sink failed")),
    )
    failing._capture_self_info({"name": "MEDRE-MC-A"})
    assert failing.group_text_budget == 148


def test_fake_diagnostics_exposes_effective_budget():
    from medre.adapters.fakes.meshcore import FakeMeshCoreAdapter

    assert FakeMeshCoreAdapter().diagnostics()["effective_max_text_bytes"] == 127
    assert (
        FakeMeshCoreAdapter(
            MeshCoreConfig(adapter_id="fake", max_text_bytes=50)
        ).diagnostics()["effective_max_text_bytes"]
        == 50
    )


async def test_oversize_group_send_fails_permanently_before_sdk_or_retry():
    session = MeshCoreSession(
        MeshCoreConfig(adapter_id="mc", message_delay_seconds=0), adapter_id="mc"
    )
    session._capture_self_info({"name": "MEDRE-MC-A"})
    commands = SimpleNamespace(send_chan_msg=AsyncMock())
    session._meshcore = SimpleNamespace(commands=commands)
    with pytest.raises(MeshCoreSendError) as raised:
        await session._send_real("", "é" * 75, channel_index=1)
    assert raised.value.transient is False
    commands.send_chan_msg.assert_not_awaited()


@pytest.mark.parametrize(
    "payload,expected",
    [
        ({"body": "current", "text": "unstyled"}, "unstyled"),
        (
            {
                "body": "current",
                "text": "unstyled",
                "formatting": {"version": 1, "spans": []},
            },
            "current",
        ),
    ],
)
async def test_meshcore_renderer_uses_shared_text_authority(payload, expected):
    """The radio must not choose different text from the other destinations."""
    from datetime import UTC, datetime

    from medre.core.events import CanonicalEvent, EventMetadata
    from medre.core.rendering.renderer import RenderingContext

    from medre.adapters.meshcore.renderer import MeshCoreRenderer

    config = MeshCoreConfig(adapter_id="mc", relay_prefix="")
    event = CanonicalEvent(
        event_id="text-source",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(UTC),
        source_adapter="source",
        source_transport_id="node",
        source_channel_id="0",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload=payload,
        metadata=EventMetadata(),
    )
    result = await MeshCoreRenderer(configs={"mc": config}).render(
        event,
        RenderingContext(
            target_adapter="mc",
            target_channel="0",
            target_platform="meshcore",
            delivery_strategy="direct",
        ),
    )
    assert result.payload["text"] == expected


@pytest.mark.parametrize(
    "payload",
    [
        {"body": "valid body", "text": 42},
        {"body": 42, "text": "unstyled"},
        {"body": None, "text": "unstyled", "formatting": {"version": 1, "spans": []}},
    ],
)
async def test_malformed_canonical_text_never_becomes_radio_content(payload):
    """Reject malformed source text before packet rendering or native dispatch."""
    from datetime import UTC, datetime

    from medre.core.events import CanonicalEvent, EventMetadata
    from medre.core.rendering.renderer import RenderingContext

    from medre.adapters.meshcore.renderer import MeshCoreRenderer

    event = CanonicalEvent(
        event_id="invalid-source",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(UTC),
        source_adapter="source",
        source_transport_id="node",
        source_channel_id="0",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload=payload,
        metadata=EventMetadata(),
    )
    renderer = MeshCoreRenderer(
        configs={"mc": MeshCoreConfig(adapter_id="mc", relay_prefix="")}
    )
    with pytest.raises(ValueError, match="must be text"):
        await renderer.render(event, RenderingContext("direct", "mc", "0", "meshcore"))


@pytest.mark.parametrize("invalid", [42, None, False, ["hi"]])
async def test_delivery_rejects_non_string_rendered_text_before_native_send(invalid):
    """A caller-created RenderingResult cannot bypass source text validation."""
    from medre.core.contracts.adapter import AdapterPermanentError
    from medre.core.rendering.renderer import RenderingResult

    adapter = MeshCoreAdapter(MeshCoreConfig(adapter_id="mc", connection_type="fake"))
    malformed = RenderingResult(
        event_id="invalid-wire",
        target_adapter="mc",
        target_channel="0",
        payload={"text": invalid, "channel_index": 0},
    )
    with pytest.raises(AdapterPermanentError, match="must be a string"):
        await adapter.deliver(malformed)
