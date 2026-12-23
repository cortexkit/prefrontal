# Thalamus reply method reader samples

The original manifest (`SHA256SUMS` in Thalamus's
`shared-thalamus-reply-method-v1` capture bundle) has digest
`1d56f48bcc1eedc61952c3ffff6b8d15761e99daaa2a859187b933e4dbe5cc70`.
It and all 71 entries were verified before copying. The two
`claude-to-model-runner-native-export*.json` files replace the builder's temporary
directory in `info.location.directory` with `/synthetic/thalamus-reply-method-v1`.
The other 68 JSON files are unchanged. The manifest here hashes the sanitized
set and this README.

These are synthetic conversations served by Thalamus, not by a mock wire encoder. They use the llm-runner 0.10.38 wire format. The applied method in `session.head` is the method at the head cursor: the last durable change can already be visible there even though the next message has not started. The previous message still carries its own writing method.

Production does not declare `reply_method`. The `-legacy` samples were served with declaration off, including sessions that already had method facts in their store. Their shape is suitable for the existing strict readers. The other samples enable only the declaration seam (`THALAMUS_TEST_REPLY_METHOD=1` in a `test-support` build).

## Reading the files

- The per-host reader tests use synthetic OpenCode 2, Pi and Claude Code transcript bodies and durable run records. The JSON files are the results of `role.describe`, `session.read`, `session.history` in display form, `session.head`, and `session.plan_view`; the live file is the subscription's frames. The plain read has no `reply_method` members. In the opt-in read, only the stamped assistant entries carry the field, beside `mid`, not inside `message`.
- The OpenCode 2 mid-run case exercises dispatch, a harness step, and the runner's real durable apply and replay path. It starts with `say`, applies `text` together with a rich UI change, attaches in the gap before the next words, and clears the method with `null`. The reader uses the method at the attach cursor for the next words. After a restart at the durable clear boundary, the head omits the method and earlier assistant entries still carry `say` or `text`.
- The Claude Code mid-run case uses the same durable apply path with a synthetic Claude Code transcript. It starts under `text`, applies `say` and then clears it. Each attach captures the head and the next words, with no change event replayed from before the head's cursor. Pi does not apply changes mid-run.
- The Model Runner move uses a parked synthetic Claude Code journal and the app's freeze and translate dispatch. The source map gives the method only to the source assistant's own row. The result-only user row has `id: null` and `merged_into` and cannot lend a method to the assistant. The other assistant has no recorded method. The native export has no new member. The OpenCode 2 move uses the same journal fixture but dispatches into a private, pinned OpenCode 2.5.1 instance. Magic Context's move list has no new member. The imported-display samples report durable facts at the translated message ids from a test inspection of the store, not a public route.

## Reproduce

In a disposable Linux build checkout, set `THALAMUS_REPLY_METHOD_SAMPLES` to an empty writable directory outside the sources. Run these filtered tests once with `THALAMUS_TEST_REPLY_METHOD=1` and once with `THALAMUS_TEST_REPLY_METHOD=0`:

```sh
cargo test --locked -p thalamus-harness-runner --features test-support reply_method -- --nocapture
cargo test --locked -p thalamus-harness-module --features test-support reply_method_moves_only_the_source_assistant_stamp -- --nocapture
```

With `THALAMUS_OPENCODE2_BIN` pointing to OpenCode 2.5.1 and `THALAMUS_TEST_HOLDER_IMAGE` pointing to the harness built with `test-support`, also run in both modes:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib --run-ignored only -E 'test(real_reply_method_move_to_opencode)'
```

Test-generated session ids and some cursors can vary from run to run. Use `sha256sum -c SHA256SUMS` for the supplied set, not to compare these ids across regenerations.
