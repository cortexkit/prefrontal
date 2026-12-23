# broca 0.7 wire samples

These are exact, unnormalised UTF-8 bytes captured through broca's real serve loop over synthetic, temporary sessions. No production session, provider account, live service or host project was read. JSON bodies have no added final newline. All 21 JSON files parse, and their payloads contain no host project paths.

## Provenance and envelopes

The captures come from `crates/broca-module-serve/tests/contract_samples.rs`:

- `role.describe.before.json` was captured before the new declarations; `role.describe.after.json` is after. Removing only `call_identity` and `system_text_default` from the latter produces byte-identical former bytes. Both use the same synthetic configuration, with compaction disabled; neither is a query of a running production service.
- `session.history.json`, `tool_started*`, `tool_finished*`, `session.head.completed.json`, `run.event*` and `run.skipped*` belong to one synthetic tool run. Its history and both lifecycle events have the same durable call key and schema pin.
- `session.head.error.fractional.json` and `session.head.error.missing-delay.json` are separate synthetic terminal-error fixtures. They show an exact 1.5-second delay versus an absent delay, and a recorded reset time. Their summary fields were compared with the named run's real `run.status` reply. Paused and interrupted negative cases passed too.
- `approved.*` belong to a scoped, synthetic approved-call WAL, replayed through the real serve path. Preparation is WAL sequence 5, approval is 6, dispatch intent is 7, and the result is 8. Read attribution, `run.tool_calls`, display history and live events all preserve the recorded preparation key ending in `:5`, not the later intent sequence. These fixtures are independent session incarnations; do not join unrelated fixture groups by their temporary bind names.
- RPC files retain their `{ "result": ... }` envelope. `*.frame.json` retain the full `session.subscribe` envelope, including cursor, unit and stream sequence. The corresponding bare tool-event files are the exact raw nested `event` bytes, not re-serialised projections.
- `run.event.get.json` and `run.skipped.get.json` retain the claim-check RPC replies. `run.event.json` and `run.skipped.json` are the exact JCS bytes returned in each reply's `jcs` string. Both newly minted references are v2.

The approved `tool_started` is the existing preparation lifecycle boundary, before dispatch. It therefore has a known call key but no dispatched schema pin yet. Its finished event and post-dispatch history have the recorded pin. No second start was invented merely to add metadata.

## Direct pins

| Crate | Version |
| --- | --- |
| cortexkit-role-llm-runner | =0.7.5 |
| cortexkit-role-llm-runner-conformance | =0.15.6 |
| cortexkit-role-compaction-provider | =0.7.1 |
| cortexkit-role-tool-provider | =0.12.1 |
| subc-protocol | =0.33.0 |
| subc-transport | =0.14.0 |
| subc-control | =0.33.0 |
| subc-client-rs | =0.31.0 |

The graph did not force tool-provider 0.13. The result-format name remains `content/v1`; no consent-hold format rename is made. Older transitive contract versions remain where other pinned dependencies require them.

## Declarations, persistence and default-byte exception

- New runner groups: `call_identity`, `system_text_default`.
- Compaction Setup does **not** declare `ride_wait_max_ms`, `view_apply` or child-run `session_retention`, because those optional promises are not implemented.
- New optional frozen provider field: `schema_pins`, guarded by the must-understand WAL feature **`tool-schema-pins/v1`**. Register that feature in Magic Context's dashboard and astrocyte's reader before this build writes such sessions. There is no new WAL record type. Only new plan admissions freeze these catalog facts; legacy non-plan tools and old manifests retain unknown/absent pins.
- WAL addresses, leases, store keys and provider conversation IDs retain the full bind triple. New external references omit the root and use bare runner `broca`. V1 handles still resolve; a v2 pair shared by roots refuses as ambiguous. Queued events retain their minted reference in both body and publication headers.
- Ordinary default `session.read` and all `run.status` bytes are unchanged. There is one correction: approved-call `session.read` attribution and corresponding tool-result delivery `call_key` values now use the key recorded on the intent instead of incorrectly deriving the later intent sequence. `run.tool_calls` already preserved the recorded key. No new member is added to default reads or statuses.
- Other permitted wire additions are the two describe groups, display/live `call_key` and `schema_pin`, error-head `last_run_error`, and newly emitted v2 reference values.

## Golden changes

1. `crates/broca-module-serve/tests/golden/role_describe.head_additions.json`: only the two capability names were added.
2. `crates/broca-wire/tests/golden/role_describe.json`: only the same two capability names were added.
3. `crates/broca-wire/tests/golden/role_describe_reader.json`: only the same two capability names were added; its previous writer-group exclusions remain.
4. The inline golden in `crates/broca-module-serve/tests/it/wal_known_features.rs`: adds the sorted `tool-schema-pins/v1` probe line.
5. The inline interpreted-feature table in `crates/broca-wal/src/framing.rs`: adds the new feature and pins its literal spelling; all previous entries remain.

The v1 session-reference fixture was kept byte-for-byte. Legacy head and ordinary read/stream golden coverage remains in place.

## Verification

Focused real-serve tests checked ordinary/legacy calls, all four approved-call surfaces, error heads with/without fractional timing, paused/interrupted absence, new run events and `run.skipped`. Additional focused tests cover actual daemon-catalog capability lookup, admission freeze, exact pinned dispatch bytes, the WAL feature fence, both reference forms and ambiguity, and the scripted HTTP failure adapter.

The full SDK conformance suite was **not** credited as run: this Linux checkout has no staged or PATH `ck-subc`. The adapter hooks compile, and its HTTP failure fixture was exercised directly. Generic Chat HTTP errors do not carry provider reset timestamps; the separately seeded terminal-error serve fixture checks exact reset propagation and equality with `run.status`.

The full kit also covers cases that did not run for this recording: the three `call_identity_*` cases, the three `head_last_run_error_*` cases both `system_text_default_*` cases, and process-kill cases, including:

- `crash_at_Admitted`, `crash_at_SendRecorded`, `crash_at_StepRecorded`, `crash_at_DispatchIntent`, `crash_at_ToolResultRecorded`, `crash_at_Terminal`;
- `run_result_interrupted_not_cancelled`, `structured_output_frozen_across_restart`, `tags_resolve_answers_the_current_lineage`, `compaction_setup_durable_once`, `crash_at_RetentionTombstoned`.

`session_retention_pending_durable` and `user_commands_outcome_unknown` are additional kill cases gated on groups broca does not declare.

## SHA-256

The table below hashes the exact bytes in each JSON file (no newline added).

| File | SHA-256 |
| --- | --- |
| `approved.run.tool_calls.json` | `37f14cc85e54557fdc4e20874862f24cf16573ec01dab1d15dd129a764d82b0a` |
| `approved.session.history.json` | `5dce0eff22e15a91432876e8e05fe2c1ae8751ac7f5450a2da2323f7ea5b4c7b` |
| `approved.session.read.json` | `a36cb652ca21a93d2926b189e361cc61b57dc7cc35f08ce98f5bd4fd728d394b` |
| `approved.tool_finished.frame.json` | `0c63291bf06027413dd532dcb6f4ca763e4c7e38faf67716e5875b8ad8387b2d` |
| `approved.tool_finished.json` | `0e72ab584f955119aeb47647ba1d3133c97255e3102be918a9fdcb180b742cfe` |
| `approved.tool_started.frame.json` | `b22790ea8a428992e189ad1dac400637d4513992b909a413869076240b7fd81d` |
| `approved.tool_started.json` | `1fdbd242fdb028b8a44d5feb3db73429c3b3350000564e307c0410c454d94f66` |
| `role.describe.after.json` | `2e7872593c0e4aa537284c3106409272ede672a3566547bbb86dd13bcf61e09e` |
| `role.describe.before.json` | `5c182157802b48fbc00481b2bd37c7c6bb179296c5948fc219460ca993fbad3b` |
| `run.event.get.json` | `b811e4c86c62b0f62bc5200ec0f471bf7b7136365077addd3fe8df31a89a3895` |
| `run.event.json` | `11aed3e735464672ef27003a8b737f972d56dd6392ad2184d8e6c2280879a12a` |
| `run.skipped.get.json` | `5abb85525df900b25db0209b2443d8d82a70a7d9d6a20c91dece98bf43cc494f` |
| `run.skipped.json` | `a2b530b4706d53fbefa2c77590a40ba182d700592b9aba384991dd066d9c9836` |
| `session.head.completed.json` | `1087ed11c22fce71f33ced1ec26a0219a67a779ff2d99bd3d7259dc427e7900a` |
| `session.head.error.fractional.json` | `46f29ae0ad43e7ddffbd95d362938384d1b7b6e416d2254339221ba41017bf3d` |
| `session.head.error.missing-delay.json` | `3ecebdb85bd31a9369e6fdf9d824803bd76302f1dfa37e3d60f72e21a36ff3e3` |
| `session.history.json` | `9a0c7a1083ce1d7bcf51a0d0efc9e5b40eb709092116d22b9f326939aa8fe995` |
| `tool_finished.frame.json` | `56fe2c46173e788654b6f1732d3db724affb529651eca7410681b04b5595128d` |
| `tool_finished.json` | `3c5eceb62ea7659f9c45b0535214d845139f619b6313f2653649ff5c23f98225` |
| `tool_started.frame.json` | `e5a6e62bfffb0a8f5c41e30192907b20e7762f8e44108a57a45ebd84df946164` |
| `tool_started.json` | `1a297482f4d0bfaab2510ae4a461e934b2080c0af4a885970d8617cb4981e99d` |
