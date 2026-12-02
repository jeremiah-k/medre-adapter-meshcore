"""Cross-transport default relay-prefix attribution in the MeshCore renderer.

Unset (``None``) ``relay_prefix`` composes
``[{origin_code}] {sender5}/{origin_label}: `` via core's
``format_default_relay_prefix``, omitting ``/{origin_label}`` when no label
resolves, rendering ``{sender_short}: `` for same-transport or unknown origins,
disabling attribution on ``""``, and validating custom templates strictly
against MeshCore's truncatable label set.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from medre.core.events import CanonicalEvent, EventMetadata, NativeMetadata
from medre.core.rendering.renderer import RenderingContext

from medre.adapters.meshcore.limits import GROUP_TEXT_BYTES
from medre.adapters.meshcore.renderer import MeshCoreRenderer
from medre.config.adapters.meshcore import MeshCoreConfig

TARGET = "mc-node"


def _message(
    *,
    sender: str = "@sam:example.org",
    text: str = "Hello from Matrix",
    native: dict[str, object] | None = None,
) -> CanonicalEvent:
    metadata = (
        EventMetadata(native=NativeMetadata(data=native)) if native else EventMetadata()
    )
    return CanonicalEvent(
        event_id="meshcore-default-prefix-proof",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(UTC),
        source_adapter="source",
        source_transport_id=sender,
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"text": text},
        metadata=metadata,
    )


def _project(**fields: Any):
    def _fn(*_args: Any, **_kwargs: Any) -> dict[str, str | None]:
        return {"source_sender_label": "Sam Lakes", **fields}

    return _fn


@pytest.fixture
def renderer(monkeypatch: pytest.MonkeyPatch) -> MeshCoreRenderer:
    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.project_source_fields",
        _project(source_platform="matrix"),
    )
    return MeshCoreRenderer(configs={TARGET: MeshCoreConfig(adapter_id=TARGET)})


async def _render(
    renderer: MeshCoreRenderer,
    event: CanonicalEvent | None = None,
    **ctx_overrides: Any,
):
    return await renderer.render(
        event or _message(),
        RenderingContext(
            target_adapter=TARGET,
            target_channel="0",
            target_platform="meshcore",
            delivery_strategy="direct",
            **ctx_overrides,
        ),
    )


def test_default_config_selects_composed_attribution() -> None:
    config = MeshCoreConfig(adapter_id=TARGET).validate()
    assert config.relay_prefix is None
    assert config.origin_label == ""


def test_explicit_yaml_null_selects_composed_attribution() -> None:
    settings = yaml.safe_load("relay_prefix: null")
    assert MeshCoreConfig(adapter_id=TARGET, **settings).validate().relay_prefix is None


async def test_matrix_source_renders_origin_code_with_label(
    renderer: MeshCoreRenderer,
) -> None:
    result = await _render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "[MA] Sam L/MatrixRoom: Hello from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] Sam L/MatrixRoom: "
    assert result.metadata["relay_prefix_template"] == "[MA] {sender5}/{origin_label}: "


async def test_matrix_source_without_label_omits_label_segment(
    renderer: MeshCoreRenderer,
) -> None:
    result = await _render(renderer)
    assert result.payload["text"] == "[MA] Sam L: Hello from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] Sam L: "
    assert result.metadata["relay_prefix_template"] == "[MA] {sender5}: "


async def test_explicit_empty_route_origin_label_omits_label_segment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.project_source_fields",
        _project(source_platform="matrix"),
    )
    renderer = MeshCoreRenderer(
        configs={TARGET: MeshCoreConfig(adapter_id=TARGET)},
        source_attribution={"source": SimpleNamespace(origin_label="ConfiguredRoom")},
    )
    result = await _render(renderer, source_origin_label="")
    assert result.payload["text"] == "[MA] Sam L: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "[MA] {sender5}: "


@pytest.mark.parametrize(
    ("platform", "code"),
    [
        ("matrix", "MA"),
        ("bitchat", "BC"),
        ("telegram", "TG"),
        ("discord", "DS"),
        ("meshtastic", "MT"),
        ("lxmf", "LX"),
        ("xmpp", "XM"),
        ("simplexchat", "SC"),
        ("chatmail", "CM"),
    ],
)
async def test_foreign_origin_codes_render_tagged(
    renderer: MeshCoreRenderer,
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
    code: str,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.project_source_fields",
        _project(source_platform=platform, source_sender_label="River"),
    )
    result = await _render(renderer, source_origin_label="BridgeRoom")
    assert result.payload["text"] == f"[{code}] River/BridgeRoom: Hello from Matrix"
    assert (
        result.metadata["relay_prefix_template"]
        == f"[{code}] {{sender5}}/{{origin_label}}: "
    )


async def test_same_transport_source_renders_untagged(
    renderer: MeshCoreRenderer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.project_source_fields",
        _project(source_platform="meshcore", source_sender_label="River"),
    )
    result = await _render(renderer, source_origin_label="EastRidge")
    assert result.payload["text"] == "River: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "{sender_short}: "


@pytest.mark.parametrize("platform", [None, "unknown-mesh"])
async def test_unknown_origin_renders_untagged_sender(
    renderer: MeshCoreRenderer,
    monkeypatch: pytest.MonkeyPatch,
    platform: str | None,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.project_source_fields",
        _project(source_platform=platform, source_sender_label="River"),
    )
    result = await _render(renderer, source_origin_label="EastRidge")
    assert result.payload["text"] == "River: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "{sender_short}: "


@pytest.mark.parametrize("label", ["   ", "\x07"])
async def test_sender_fallback_skips_blank_and_non_printable_labels(
    renderer: MeshCoreRenderer, monkeypatch: pytest.MonkeyPatch, label: str
) -> None:
    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.project_source_fields",
        _project(
            source_platform="simplexchat",
            source_sender_label=label,
            source_sender_short_label="Riv",
        ),
    )
    result = await _render(renderer, source_origin_label="SimpleX Group")
    assert result.payload["text"] == "[SC] Riv/SimpleX Group: Hello from Matrix"


async def test_empty_prefix_disables_attribution(
    renderer: MeshCoreRenderer,
) -> None:
    renderer._configs[TARGET] = replace(renderer._configs[TARGET], relay_prefix="")
    result = await _render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_custom_template_preserves_meshcore_truncation_and_origin_code(
    renderer: MeshCoreRenderer,
) -> None:
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET],
        relay_prefix="[{origin_code}] {sender5}/{origin_label4}: ",
    )
    result = await _render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "[MA] Sam L/Matr: Hello from Matrix"


@pytest.mark.parametrize("template", ["{unsupported}: ", "{sender!r}", "{sender:10}"])
async def test_custom_template_rejects_unknown_placeholders(
    renderer: MeshCoreRenderer, template: str
) -> None:
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix=template
    )
    with pytest.raises(ValueError, match="Invalid relay_prefix"):
        await _render(renderer)


async def test_default_prefix_counts_against_single_packet_byte_budget(
    renderer: MeshCoreRenderer,
) -> None:
    renderer._configs[TARGET] = replace(renderer._configs[TARGET], max_text_bytes=32)
    result = await _render(renderer, source_origin_label="MatrixRoom")
    text = str(result.payload["text"])
    assert text.startswith("[MA] Sam L/MatrixRoom: ")
    assert len(text.encode("utf-8")) <= 32
    assert result.truncated is True
    assert result.metadata["max_text_bytes"] == 32


async def test_default_prefix_composes_with_multipart_radio_budget(
    renderer: MeshCoreRenderer,
) -> None:
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET],
        max_text_bytes=48,
        max_text_parts=4,
    )
    result = await _render(
        renderer,
        _message(text="alpha bravo charlie delta echo foxtrot golf hotel"),
        source_origin_label="Room",
    )
    assert result.radio_plan is not None
    assert len(result.radio_plan.parts) > 1
    assert result.radio_plan.parts[0].wire_text.startswith("[MA] Sam L/Room: ")
    assert all(part.wire_bytes <= 48 for part in result.radio_plan.parts)
    assert result.metadata["max_text_bytes"] == min(48, GROUP_TEXT_BYTES)


@pytest.mark.parametrize("available_body_bytes", [-1, 0, 1, 2])
async def test_single_packet_budget_requires_a_complete_body_code_point(
    renderer: MeshCoreRenderer, available_body_bytes: int
) -> None:
    prefix = "[MA] Sam L/Étage: "
    budget = len(prefix.encode("utf-8")) + available_body_bytes
    if available_body_bytes < 2:
        with pytest.raises(ValueError, match="no room for the message body"):
            await _render(
                renderer,
                _message(text="é!"),
                source_origin_label="Étage",
                max_text_bytes=budget,
            )
    else:
        result = await _render(
            renderer,
            _message(text="é!"),
            source_origin_label="Étage",
            max_text_bytes=budget,
        )
        assert result.payload["text"] == prefix + "é"
        assert result.truncated


async def test_unusable_sender_leaves_no_prefix_metadata(renderer, monkeypatch):
    from medre.core.rendering.attribution import RelayAttribution

    monkeypatch.setattr(
        "medre.adapters.meshcore.renderer.resolve_relay_attribution",
        lambda *args, **kwargs: RelayAttribution(
            source_platform="matrix",
            source_sender_label="\x07",
            source_sender_short_label="   ",
        ),
    )
    result = await _render(renderer)
    assert result.payload["text"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)
