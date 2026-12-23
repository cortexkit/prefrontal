# Harness delivery route requests v1

These are complete core route request bodies, including the `method` envelope.
The harness calls `delivery.receipt` to report the outcome and
`delivery.still_current` with `{effect_id, session, class}` to check whether a
delivery is still current.

The outcome-unknown callback is the initial receipt for the host-exited-resolution case. The following resolution is a sequence-2 callback. `withdrawn_by_interrupt` and `host_exited_before_landing` are terminal not-sent outcomes: core records the terminal reason and does not redrive the delivery or assume it landed. The host-exited reason is also valid as a resolution after an `outcome_unknown` callback. `request.receipt-unknown-reason.json` is the deliberate negative control and its expected `invalid_request` code is pinned separately.
 The route test seeds the issued delivery records before replay so every positive callback exercises the same receipt admission path as a real core-issued effect.
