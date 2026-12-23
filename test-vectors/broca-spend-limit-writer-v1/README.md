# Spend-limit writer samples

These are synthetic `llm-runner/v1` responses and events from a session written by the Model Runner's store actor and run loop, with a scripted budget owner, routing and model:

- `with-card`: the budget owner returned `pending` before the run's first model request.
- `admission`: routing reached the spend limit before selecting any sign-in.
- `resumed`: the `with-card` run after an `allow` verdict. It completed under the original run id, and neither current snapshot carries `spend_limit`.

Each sample includes the `run.status` and `run.result` snapshots, the projected subscription control units, and the projected run-bus events. The `with-card.head.json`, `refused.head.json`, and `resumed.head.json` snapshots follow the same run through an open card, a refusal without a card, and completion. A paused control unit and bus event are durable: they keep the answer that first paused the run. Read a current snapshot to see whether a card has since opened or closed, or if the limit's amounts have changed. On `session.head`, look for `last_run_spend_limit` beside `last_run_state`.

To regenerate, run the two clocked store-actor writer tests with a sample directory:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  BROCA_SPEND_LIMIT_WRITER_SAMPLE_DIR="$PWD/.cortexkit/internal-docs/samples/spend-limit-writer-v1" \
  cargo nextest run --locked -p broca-module --features test-clock \
  -E 'test(spend_limit_writer_rechecks_on_interval_and_reset_without_changing_request_bytes) | test(spend_limit_writer_admission_starts_without_an_account_and_refreezes_on_offer)'
```
