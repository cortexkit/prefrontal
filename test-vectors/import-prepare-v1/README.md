# Desktop status for chat import preparation

These are real `import.status` handler replies from a scratch import using
synthetic IDs, a fixed clock, and fake owners. The head's first preparation
is refused as unsupported. No Fonso exists for either chat; the hire is
waiting on the head. The next capture is after retrying the head with an
updated reader. Both chats have completed, and the hire has its supervisor.

Run the filtered `import_run::app::tests::prepare_refusal_status_and_retry`
test to check the replies and checksum manifest. To regenerate, set
`RECORD_IMPORT_PREPARE_SAMPLES=1`; `IMPORT_PREPARE_SAMPLES_DIR` can point to
a writable directory containing a copy of this README.

The Thalamus dispatcher captures in
`../thalamus-reader-checks/import-prepare-captured-v1/` are the wire fixtures
used by the decoder tests. The earlier design examples are in
`../thalamus-reader-checks/import-prepare-v1/`.
