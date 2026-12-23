# Pi plan notes through the routing handle (v1)

The cases exercise the Pi routing handle against fixture plan notes.

- `plan-notes.json`: what `handle.plan_notes()` answers. One entry per note, oldest first:
  `after_user_timestamp` is the `timestamp` of the user message the note follows, and
  `texts` are placed in order, one in-array system message each, right after that message.
  Every request of the session lists the same notes with the same texts until the module
  drops them; place them with the same bytes each time. Synchronous; fresh copies each call.
- `reports.jsonl`: what the plugin sends through `handle.report()`. `plan_notes_supported`
  per model (the module writes only on a change, so sending it on every request is fine);
  `plan_note_unanchored` when zero or several user messages in the request carry that
  timestamp. The extension turns the timestamp into the anchor entry before it reaches
  the module.
- A fork's handle answers the plan notes its base request carried and drops
  `plan_note_unanchored`.


## Wire bodies

Recorded from a real Pi 1.6.0 head by
`pi_head::open::tests::real_pi_head_a_waiting_plan_change_reaches_the_model_as_a_plan_note`
with `THALAMUS_RECORD_PI_PLAN_NOTES` set. The plan's paths are the test's own
placeholders.

- `pi-describe.reply.json`: Pi's `role.describe`, declaring `plan_notes`, `max_steps`
  and `max_output_tokens`. Equal to the shipping fixture
  `src/runner/fixtures/describe/pi-cleared.json` apart from the version string.
- `refresh-missing-note.request.json` / `.refusal.json`: a `session.refresh` under
  `notes_until_rebuild` whose system text changed, sent without `system_note`. Refused
  `invalid_params {field: "system_note"}`; nothing is recorded.
- `refresh-notes-until-rebuild.request.json` / `.reply.json`: the same change with its
  `system_note`, accepted while a run is in progress (`applies_from_next_run: false`,
  `pending.policy: "notes_until_rebuild"`).
