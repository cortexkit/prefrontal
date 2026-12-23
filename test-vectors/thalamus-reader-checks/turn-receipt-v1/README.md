# thalamus-turn-receipt-v1

Reader samples for the turn receipt: a send that starts its own turn at once gets
`delivered: {"as": "turn", "ref": R}` from `session.send_status`, and from a repeated
`session.send`, once its run R has started. The receipt stays after R ends.

Every reply here was produced by the runner's real `session.send` and
`session.send_status` handlers (`Runner::dispatch`), on the OpenCode 2 stand-in host, by
the tests in `crates/thalamus-harness-runner/src/runner/tests_turn_receipt.rs`.

## Files

Each file holds `about` and `steps`. Each step has `step`, `method`, `params` and the
handler's `reply`, in the order the calls were made:

| step | what happened before it |
|---|---|
| `send` | nothing: the first `session.send`, answered before the host has the prompt |
| `send_status_started` | the host took the prompt and its turn is running |
| `send_repeated_started` | the same `session.send` again while the turn runs |
| `send_status_ended` | the host answered and the turn ended |
| `send_repeated_ended` | the same `session.send` again after the turn ended |

- `first-send.json`: the first send, which admits the session (no `delivery`).
- `legacy-queue-on-idle.json`: `delivery: "queue"` on an idle session.
- `idle-delivery-list-idle-start.json`: `delivery: ["idle_start"]` on an idle session.
  Its first reply names no `run_id`: the run is created when the runner picks
  `idle_start`.

`send_status_ended` in each file is the `send_status` after the run ended.

## What a reader should check

- The first `send` reply is `pending` and has no `delivered`.
- Every later reply has `delivered.as == "turn"` and `delivered.ref == run_id`, with
  `state` `active` while the turn runs and `finished` after it.

## Regenerating

On the Linux build server, from the repository root:

```sh
THALAMUS_TURN_RECEIPT_SAMPLES=$PWD/turn-receipt-samples \
  cargo test --locked -p thalamus-harness-runner --lib turn_receipt
```

Run ids depend only on the session and send ids, so the files come out the same each
time. `SHA256SUMS` lists each file's digest (`sha256sum -c SHA256SUMS`).
