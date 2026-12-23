# Room reads with verified form answers

Sample captured from `rooms.read` for a room post citing an answered form. The
single `rooms-read.json` file pins the event body that desktop and phone readers
receive.

## `body.verifiedWords`

The `ask` entry includes `question`, `options`, `answer`, `answered_at`,
`channel`, and `clarification_count`. Its optional `form_answers` member records
each answered form question in display order:

- `question_id`, `title` and, when present, `subtitle` are the definition stored
  at the revision the person answered.
- `selected_options` contains only the offered options the person selected. Each
  entry has its `label` and, when present, its `detail`. Text answers and
  free-text answers supplied in an `own` value have no `selected_options`
  member; their text remains in `answer`.

Old `ask` entries without `form_answers` remain valid. As before, this text is
plain user-visible text, not markup.

`SHA256SUMS` covers the JSON sample. Regenerate through
`phone_watch::tests::room_verified_words::app_reads_capture_form_verified_words_v2`
with `RECORD_ROOM_VERIFIED_WORDS_FORM_SAMPLES=1`.
