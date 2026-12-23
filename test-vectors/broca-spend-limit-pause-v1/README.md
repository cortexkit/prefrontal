# Spend-limit pause reader samples

These are synthetic payloads from Model Runner's real read and event projectors. All three
captures use `example-run`; no provider, budget owner, routing service, or live store was used.

| Prefix | Run state |
| --- | --- |
| `with-card` | Paused at the project limit, with approval card `example-card` open. |
| `refused` | The same limit refusal without an open card. `card_id` is omitted, not `null`. |
| `completed` | The with-card run after a recorded resume and successful completion. The current replies omit `spend_limit`; the event history retains the earlier pause. |

`*.run_status.json` and `*.run_result.json` are response bodies. `*.control.json` contains
selected subscribe control frames (`paused` and, after completion, `run_finished`).
`*.bus.json` contains the corresponding `run.paused` and `run.ended` v1 payload bodies, in
order; the files are pretty-printed arrays, not signed bus wire envelopes. A pause uses
`reason` on the control frame and `pause_reason` on the bus. The private request id, question,
and wall-attempt sequence are not served.

To regenerate from the checked-in test-only writer, e.g. on Linux:

```sh
dir=.cortexkit/internal-docs/samples/spend-limit-pause-v1
nice -n 10 env CARGO_INCREMENTAL=0 BROCA_SPEND_LIMIT_SAMPLE_DIR="$PWD/$dir" \
  python3 scripts/lib/linux-quickcheck.py --tests 'test(spend_limit_pause_projects_the_contract_and_serves_reader_samples)'
(cd "$dir" && shasum -a 256 *.json > SHA256SUMS)
```
