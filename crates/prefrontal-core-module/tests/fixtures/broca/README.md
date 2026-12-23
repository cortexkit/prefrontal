# Broca wire fixtures

`SHA256SUMS` pins the JSON files in this directory. Some files are bare reply
bodies and others are RPC envelopes; keep that distinction and preserve the
lack of a trailing newline where the fixture has none.

## Run status and cancellation

`run_status.crash_orphan.json` is a bare `run.status` result. Its `interrupted`
state identifies a run left unsealed by the previous process; the cause is
not proof that the host crashed. The runner shutdown and crash samples exercise
the separate status and result shapes.

`scope_owner_mismatch.cancel.json` is a bare `{code, message, detail}` error.
`session.retract` returns the same shape for the owner-mismatch refusal.

## Credential-scoped errors

The bare status samples cover expired budgets, account limits, rate limits,
and credit refusals. They distinguish `account_ref` from `credential_id` and
cover the absence of either. In newer replies `auth_selection` can name the
credential frozen when the run was admitted. The OpenRouter case also carries
`affordable_max_tokens`, and the Code Assist case carries provider error details.
The OpenRouter credit amount and Code Assist quota reset are synthetic values; these two files match Broca's published goldens byte for byte (Broca commit 139740624).

`run_status.entitlement_error_cline_pass.json` is a synthetic RPC envelope with
`class: permanent`, HTTP 403 and `provider_code: ENTITLEMENT_ERROR`. Its message
contains a JSON provider error; the reply does not identify the credential.
`run_status.frozen_auth_selection.json` exercises the same refusal with an
explicit `auth_selection`. `run_error.billing_exhausted_anthropic_platform_low_credit.json`
is an error object rather than a whole reply and uses a synthetic credential
and provider request ID.

## Queued sends and durable delivery receipts

The provisional status goldens pin pending, delivered-steer and started replies;
their submission IDs are not run IDs. The ordered resend step and turn fixtures
are RPC envelopes with `@RUN_ID@` as the run placeholder.
`pinned_broca_provisional_and_ordered_resend_goldens_decode` exercises the ordinary
send decoder with all five replies.

## Skipped run events

`bus_event.run_skipped.example.json` models a `run.skipped` marker for a gap in
one session. The headers carry `kind`, `session_ref`, `epoch` of the last skipped
event and `seq` (`to_seq`). There is no `run_id`: a gap can span runs. `body_jcs`
is the canonical JSON body served by `run.event.get`.

The message ID is the lowercase SHA-256 of the JSON Canonicalization Scheme (JCS) array
`[epoch, session_ref, from_seq, to_seq, subject]`. `from_seq` is available only in
the body, so the production decoder checks only the ID's shape.
`broca_run_skipped_sample_pins_brocas_id_formula` verifies the full derivation.
