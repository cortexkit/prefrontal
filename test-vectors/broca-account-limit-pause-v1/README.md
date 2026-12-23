# Timed account-limit pause serializer samples

These seven JSON payloads were emitted by the real WAL/control serializers and the
`ServeHandler` implementations for `run.status`, `session.head`, and a live
`session.subscribe` attachment. They are not hand-written wire examples. The test
`actor::account_limit_pause_tests::account_pause_serializer_samples_and_live_subscription_continue_together`
generated them on Linux with `BROCA_ACCOUNT_LIMIT_SAMPLE_DIR` set to this directory.
`SHA256SUMS` covers the exact JSON bytes, including their trailing newlines.

The fixture uses synthetic credential/account identifiers (`oauth:stub:example`,
`acct-example-0001`) and a fixed scheduling clock. There are no bearer tokens. Lineage ids,
file-observation times, and in-flight-step observation times are the serializers'
actual values, not normalized placeholders.

## Shapes

- `run_paused.account_limit.json`: the durable `RunPaused` reason payload. Its
  `failed_attempt_seq` references the source-classified `ModelAttemptFinished`.
- `run.status.paused.json`: `paused`, `reason` and `pause_reason` are
  `account_limit`, with the absolute `resume_not_before_ms`.
- `session.head.paused.json`: the existing `last_run_state` shape, reason-only.
  The deadline is not in the default head response; status and subscribe carry it. No transcript ordinal is added by the pause.
- `subscribe.paused.json`: the durable pause control delivered after its barrier.
- The three `*.resumed.json` files capture the same run while its resumed request
  is in flight. There is no new `RunStarted`; the original subscription receives
  the ordinary `step_started` control. Pause deadlines disappear from status,
  and the transcript ordinal remains unchanged until the response commits.

These are management response payloads and subscribe event bodies, like the
repository's wire goldens, not subc transport length prefixes/envelopes.

## Eligibility and rollout

`account_limit_pause: true` in the root `broca.jsonc` authorizes fresh runs to
freeze the policy. The default is false. Turning the switch off affects new runs;
already admitted pauses keep their frozen policy and can still be cancelled.
Absence preserves legacy request, WAL, error and pause bytes. The new health counter
is additive and present at zero even while the switch is off. Consent itself requires `account-limit-pause/v1`, so the
existing root-floor mechanism runs before the first policy-bearing `RunStarted`,
not only before the first pause. Deploy the reader before deploying/enabling the
writer. No account switch feature or routing continue-mode request is added.

Only a source-produced account disposition plus a transient error and valid,
present timing can pause. The computed floor must lie in the inclusive range
`[paused_at_ms, paused_at_ms + 60 minutes]`. A newly stale floor retains the
terminal path and increments `health.check.metrics.account_limit_stale_resets`.
Exactly one millisecond outside either bound is rejected. A committed pause whose
floor expires during downtime still rebuilds and wakes immediately after WAL
revalidation. Invalid/non-finite/overflowing relative timing fails closed.

The worker does not ask routing to choose another account. It resumes the frozen
selection, with the recorded output cap and byte-digest check before model I/O.
The actor revalidates run id and pause WAL sequence; the timer is only a hint.
Cancellation invalidates the wake. Shutdown leaves a committed pause intact.

## Current account-limit producers

The new disposition is attached at the transport source, not inferred by the
runner from status or message text. The existing producers of
`account_limit_exhausted` remain the classification authority:

| Producer discriminator | Source in Broca |
| --- | --- |
| Anthropic unified account-wall policy (status/reset/claim), including weekly walls | `crates/broca-provider/src/transport.rs:5080-5108` |
| ChatGPT `usage_limit_reached` with body reset/retry normalization | `crates/broca-provider/src/transport.rs:5323-5355` |
| xAI subscription `personal-team-blocked:spending-limit`; API-key billing remains permanent | `crates/broca-provider/src/transport.rs:5033-5053`, `:5398-5429` |
| Meta Responses subscription quota with required absolute reset | `crates/broca-provider/src/transport.rs:5259-5301` |
| Kimi `access_terminated_error` plus the usage-limit discriminator | `crates/broca-provider/src/transport.rs:5508-5534` |
| OpenCode Go named usage window on 429 | `crates/broca-provider/src/transport.rs:5065-5078` |
| Gemini / Code Assist typed Google RPC `ErrorInfo.reason = QUOTA_EXHAUSTED` | `crates/broca-provider/src/transport.rs:5537-5608` |
| ChatGPT websocket refused-upgrade and wrapped-error paths using the same family classifier | `crates/broca-provider/src/transport_websocket.rs:977-988`, `:1316-1337`, `:1518-1538` |

A generic 429/Retry-After without that source account disposition, credits/payment
exhaustion, authentication and context overflow keep their existing paths.
