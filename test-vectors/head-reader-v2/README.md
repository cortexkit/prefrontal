# Head reader leases v2: voice fronts

These samples extend the frozen `head-reader-v1` set with voice-front leases.
They are captured from core's real `head_reader.grant` and `head_reader.end`
handlers, using the same in-process runner stand-in, controlled daemon catalog,
and millisecond clock as v1. `operator_route` and `module_principal` are test
context, not request parameters. The runner acknowledges permission-only
`session.refresh` calls; no prompt providers are fetched.

Grant and end accept optional `purpose: "read" | "voice_front"`, defaulting to
`read`. Existing read callers and v1 samples are unchanged. Voice-front grants
resolve the unique catalog module providing `head-session-voice-front/v1` and
require the head runner's `fork_answer`, `app_readers` and `delivery_order`
groups. They last 120,000 milliseconds, rather than a read lease's 600,000.
`voice_front_unavailable` has a typed `detail.reason`: `fork_answer_missing`,
`module_missing`, `module_ambiguous`, `app_readers_missing`, or
`delivery_order_missing`. Messages for
new voice refusals are placeholders, not app-facing copy.

- `voice-grant` opens the phone's lease.
- `voice-renew` renews the same audit row, extending expiry and incrementing its
  renewal count, without resending an unchanged permission plan.
- `voice-end` ends only voice-front leases for that head from the operator app.
- `voice-module-end` ends a fresh lease from its own module's daemon-attested,
  unscoped `reserved:<module_id>` route. Scoped agents, other modules, and
  caller-authored identity fields cannot surrender that lease. Module end is
  limited to `purpose: "voice_front"`; it cannot grant, renew, list or end a
  read lease. Its audit row has reason `ended` and no operator `ended_route`.
- `refused-voice-runner` and `refused-voice-module` show the two call-start
  refusals before any lease is written or runner admission is changed.

Voice leases overlay `readers: [module]`, `senders: [{module, idle_start: true}]`
and `fork_callers: [module]`. They grant neither `interrupt` nor `attribution`.
These are admissions, not prompt inputs. They survive plan recomposition;
expiry, end, core restart, head move and retirement remove the leased admissions.
Read and voice leases for the same module and head are independent. Omitting
purpose from end retains the read-only default. List remains operator-only and
includes both purposes; read rows omit the purpose member for v1 compatibility.

Regenerate from the repository root:

```sh
HEAD_READER_V2_RECORD=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(=head_reader::tests::head_reader_voice_front_vectors_match_real_handlers)'
```

Without `HEAD_READER_V2_RECORD`, the same test checks the exact served bytes and
SHA-256 digests without writing. `SHA256SUMS` covers only the handler JSON samples.
