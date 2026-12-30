# `session.kept_on_restore` replies

These are complete requests and replies captured from the management handler
after running the real restore pass on test stores. The `session` field is the
chat address (`quick_sessions.session`), not the `qs_` record ID or the runner's
native reference. All identifiers in the samples are synthetic.

- `kept-and-suppressed`: one live quick session carried from this computer and
  two that the backup had but that don't come back: one was deleted here, and the
  deletion of the other was under way here.
- `same-computer`: both lists are empty for a restore of this computer's backup.
- `unknown-restore-run`: the requested run is no longer the latest restore.
- `not-chat-views`: a direct caller cannot read the list even when it uses Chat
  Views' harness and session names.

From the worktree root, recapture the samples:

```sh
PREFRONTAL_RECORD_SESSION_KEPT_ON_RESTORE="$PWD/test-vectors/session-kept-on-restore-v1/samples.json" \
  cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support --bins -E 'test(session_kept_on_restore_records_real_management_replies)'
```

Then run `shasum -a 256 samples.json > SHA256SUMS` in this directory.
