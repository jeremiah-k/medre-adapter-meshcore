# Relay attribution

## Group sender claims and bridge mentions

The sender_raw and sender_short_raw template variables MUST expose unannotated
wire sender claims. The sender_verification variable MUST remain unverified for
ordinary channel sender names, independently of the selected visible prefix.
Default sender labels retain their unverified annotation.

A leading MeshCore UI mention of this adapter's own SDK-advertised node name MAY
be removed from normalized group text. The original wire text and derived
message identity MUST remain unchanged as evidence. Other mentions MUST remain
intact. A sender mention alone MUST NOT create a reply relation or select the
latest previously forwarded message.

## Relay prefix

The `relay_prefix` key (`str | None`, default `None`) controls the relay prefix
prepended to outbound text. When unset (`None`), the renderer composes
origin-code attribution through core's `format_default_relay_prefix` helper:
`[{origin_code}] {sender5}/{origin_label}: ` for known foreign origins with a
resolved label, `[{origin_code}] {sender5}: ` when no origin label resolves, and
`{sender_short}: ` for same-transport or unknown origins. An explicit empty string
(`""`) disables attribution and omits `relay_prefix_*` metadata. Any other
string is a strict custom template applied by `format_checked_relay_prefix`
against the source `RelayAttribution`, and the rendered prefix counts toward
the UTF-8 text budget. Text MUST contain a body or a rendered relation
fallback before attribution is applied. A single packet that cannot retain
a complete code point of that text MUST be refused before dispatch.

MeshCore's companion display is width-constrained, so this transport
declares `sender`, `sender_short`, and `origin_label` truncatable: a
custom template MAY suffix each with a count (`{sender5}` renders the
first five Unicode code points of the value; N ≥ 1, counting code points
never bytes). Numeric suffixes on undeclared stems — such as the
fixed-width `sender_id` pubkey prefix — are unsupported placeholders rejected by configuration validation. The shared formatter semantics are specified in the
MEDRE core `docs/spec/routing-delivery.md` §17.5.5.
