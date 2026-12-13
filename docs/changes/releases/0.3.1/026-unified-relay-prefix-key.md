# Unify the relay prefix key and declare truncatable labels

Omitting `relay_prefix` or setting it to null selects composed origin-code
attribution with a compact sender label. Set it to `""` to disable attribution.

The renderer accepts `{nameN}` on `sender`, `sender_short`, and `origin_label`
to render the first N Unicode code points. Numeric suffixes on undeclared
variables, such as the fixed-width `sender_id` pubkey prefix, are rejected.
