# Broca `error.account_continue` reader samples

The timed-hold vectors include a floating-point retry hint and a hold time
derived from the error time. The before case and untimed hold do not supply
that hint. `SHA256SUMS` pins the eight JSON replies.

## Origin and shape

Broca's real `run_status_reply` and `run_result` serializers produced these answers
on a synthetic store-storage session whose scripted provider ended its step with
`provider_code: "account_limit_exhausted"`. These are serializer
answers, not complete transport responses. Tests add the standard
`{"result": <answer>}` role RESPONSE envelope around the original bytes before
calling core's wire readers; they do not change the pinned answers.

Each prefix has both a `.run.status.json` and a `.run.result.json` file:

| Prefix | `error.account_continue` |
|---|---|
| `before` | Absent |
| `after-hold-with-until` | `{"routing_code":"no_compatible_account","until_ms":1794457783960}`; also `retry_after_secs: 3600.0` on the error |
| `after-hold-without-until` | `{"routing_code":"no_compatible_account"}` |
| `after-refusal` | `{"routing_code":"account_pinned"}` |

The only changes from the corresponding `before` answer are the added member and,
for the timed hold only, `retry_after_secs: 3600.0` (a JSON float). Broca's account-move
rule derived that retry hint from a hold one hour after the error. The provider
reset remains `1900000000000`, distinct from routing's optional `until_ms`.
Neither answer names `credential_id` or `account_ref`. Tests retain those omissions
rather than synthesizing an account identity, run ID on status, or retry timestamp.

## How the tests use them

`crates/prefrontal-runners/src/broca_account_continue_samples_tests.rs` pins the
bytes. The tests named `account_continue_*` read all four cases through core's
status, result, worker, consult, Sidekick and runner-head readers. They check that
the new member never hides or changes the error around it. Core does not act on
`routing_code` or `until_ms`: its account-limit policy stays the same.
