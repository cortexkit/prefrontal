# Desktop chat import samples

Each JSON sample shows a management method, its params, and its reply bodies in
order. A watch ends after the final `import` frame; the transport stream-end is
not a JSON body. Only unscoped routes the daemon identifies as belonging to the
local `alfonso-desktop` operator app can call these methods.

The Rust `import_run_app::tests::real_handler_samples` test drives the app
handlers against a scratch store with a fixed clock, ID source, and fake owners.
`/import-sample` stands in for the test's real scratch folder. The test compares
the files and `SHA256SUMS` byte for byte.

The full sample list is in `SHA256SUMS`. The create-stop and retry examples
include:

- `status-invalid-name.json`: the head Alfonso's name was not accepted.
- `status-invalid-tag.json`: the head Alfonso's tag was not accepted.
- `retry-name-and-tag-accepted.json`: a retry after a name conflict supplies a
  new name and matching tag, and returns the head row to pending.
- `{list,status}-code-history-stopped.json`: a previously final `code_history`
  refusal now appears retryable. The old row has no owner detail recorded.
- `{list,status}-code-history-pending.json`: after retry is accepted, the same
  run is running and its head row is pending at `code_history`.
- `{list,status}-history-stopped.json`: a previously final `history`
  `invalid_params` refusal is now retryable.
- `retry-history-accepted.json`: Try again resumes the same row at `history`
  without creating another agent or repeating earlier steps.

To regenerate, run that filtered test with `RECORD_IMPORT_RUN_APP_SAMPLES=1`.
