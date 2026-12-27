# Permission rows in the person's language, v1

`list.json` is the reply of `consent.permissions` with invented rows: together they have every phrase that a row of Agent Coordination can carry in `words`.

- `subject_label`, `scope_label`, `removal_note` and `problem` each have their text in `words` when they're on the row. `words.problem` is the text of `problem.text`; `problem.reason` stays for the app.
- The English on the row is letter for letter what the phrases give.
- A row whose words don't fit the contract, for example because a tool's name is too long, has no `words` at all.
- `words` is only for showing. It's no part of a row's `id` or of a removal.

The test `permission_row_words_match_the_recorded_rows` makes the rows with the functions that serve the Permissions page. Set `UPDATE_PERMISSION_WORDS_VECTORS=1` to record them again.
