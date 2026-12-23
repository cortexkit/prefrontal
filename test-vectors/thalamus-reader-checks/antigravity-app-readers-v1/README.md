# Antigravity app readers samples v1

These are `llm-runner/v1` bodies from one real Antigravity chat whose plan names
`occipital` (Chat Views) as a reader (llm-runner `app_readers`). The recorder calls
the runner's dispatcher and pretty-prints its JSON answers and refusals without
changing the values. Readers: Occipital (Chat Views) and Prefrontal.

| File | Caller | Request | What it shows |
| --- | --- | --- | --- |
| `role-describe.json` | owner | `role.describe {}` | The Antigravity route declares `app_readers`. |
| `session-send-with-readers.json` | owner | `session.send` with `plan.readers: ["occipital"]` | The request and its accepted answer. The plan's readers are admitted and kept with the session. |
| `reader-session-head.json` | `occipital` | `session.head {}` | The head a named reader gets. It has no `sender` member, because a reader has no send grant. |
| `reader-session-history-display.json` | `occipital` | `session.history {"form":"display"}` | The chat's display page as the reader sees it, the same page the owner gets. |
| `non-reader-refusal.json` | `stranger` | `session.head {}` | A module the plan doesn't name is refused `scope_owner_mismatch`, and the refusal names no owner. |

The test that records these samples also checks more than the files show. The reader's
`session.read` (default and with display facts), raw `session.history` and `run.status`
equal the owner's answers. The reader's `session.subscribe` replays events. The reader's
`session.send` is refused `scope_owner_mismatch`. A module the plan doesn't name is
refused `scope_owner_mismatch` on every one of those reads and on `session.subscribe`.

## Provenance

Recorded on Linux by
`antigravity::host::tests_real::real_antigravity_admits_plan_named_readers`, using the
pinned Google Antigravity agent 1.5.29. The agent was fetched and verified by
`probes/antigravity-linux/fetch.sh` on a networked builder, then extracted and run in
an offline job. The agent talks only to the loopback Cloud Code stand-in in
`probes/antigravity-linux/stand-in.py` and receives no Google credentials. The test's
fake tool provider answers `echo`. The bodies keep the run's generated IDs, times and
digests, so a new recording won't have identical bytes.

To record again, fetch the agent, verify it and extract it on Linux. Then export
`THALAMUS_ANTIGRAVITY_BIN` with the absolute path to the executable. From the
repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
printf '[profile.default]\nslow-timeout = { period = "90s", terminate-after = 2 }\n' > "$out/nextest.toml"
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_APP_READERS="$out/bodies" \
  cargo nextest run --locked --config-file "$out/nextest.toml" -p thalamus-harness-module \
    --features test-support --lib --run-ignored only \
    -E 'test(=antigravity::host::tests_real::real_antigravity_admits_plan_named_readers)'
```

The recorder needs an output directory that doesn't exist yet. To verify the samples,
run `sha256sum -c SHA256SUMS` from this sample directory.
