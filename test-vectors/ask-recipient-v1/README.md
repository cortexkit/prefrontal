# Ask recipient samples, v1

Birch filed the questions. Ada is Birch's supervisor.
An app sends `with_recipient: true` only where `ask-recipient/v1` is declared.
The flag lets the person read a question and its attachments without letting them answer it on Ada's behalf.
`artifact.stat` and `artifact.read_range` serve such a question's files without the flag, and refuse members they don't know.

- `get-open.json` shows a question waiting for Ada's answer.
- `get-answered.json` shows Ada's answer.
- `get-ended.json` shows a question that ended while it was with Ada.
- `get-person.json` shows a question that Ada passed on to the person. The reply has no `recipient`.
- `get-without-member.json` shows the `null` reply when the app leaves out `with_recipient` for a question with Ada.
- `record-open.json` shows the tool display record when Birch asks Ada.
- `record-completed.json` shows the completion record when Ada answers.

The test records the replies from the management handler and the records from
the tool display writer. It replaces the generated ask ID and duration in
`record-open.json` with fixed values. Set `UPDATE_ASK_RECIPIENT_VECTORS=1` when
running `ask_recipient_vectors_match_real_handler_and_display_records` to
regenerate the JSON files and `SHA256SUMS`.
