# Rendered ask-resolution notices v1

Magic Context's historian removes system reminders from user messages but keeps
the user's ask answers by matching core's notice text exactly. **Any change to
these vectors must be announced to Magic Context (MC) before it ships.** An
update of this directory is a change to that cross-component text contract, not
just a snapshot refresh.

Each JSON file contains one JSON string. Decode it to obtain the exact UTF-8
text delivered to the head (the main agent that filed the ask), including the
inbox envelope, attribution header, body, punctuation, neutralization, and
newlines. The JSON file itself is
pretty-printed with a final newline; that file newline is not part of the
decoded notice.

| File | Case |
| --- | --- |
| `single-option.json` | `user_answer`: one selected option from a single-choice ask. |
| `typed.json` | `user_answer`: typed text containing `<`, newlines, quotes, and reminder-like tags, passed through the real neutralizer. |
| `form.json` | `user_answer`: round one of a two-question form, with an explicit choice and an omitted answer filled from its recommendation. |
| `two-round-follow-up.json` | `user_answer`: the same form answered after a follow-up, including the retained first-round answers and the second-round answer. |
| `dismissal.json` | `user_answer`: authenticated operator dismissal without choosing an option. |
| `clarification.json` | `user_clarification`: a user clarification request containing a newline and quotes. |
| `batch.json` | The single-option and typed notices delivered together, in that order, with each envelope intact and the production batch separator between them. No unconfirmed-notice footer is present. |
| `SHA256SUMS` | SHA-256 of each JSON file, sorted by filename. |

The producer test records each resolution through the real migrated store:
`persist_answer` and `persist_form_answers_by_at_revision` reach
`record_ask_answer_conn`, `resolve_user_ask_by` reaches
`record_ask_resolution_conn`, and `request_ask_clarification` reaches
`record_clarification_conn`. It loads the resulting head-targeted inbox items
and calls `render_item` with core's template catalog. The batch uses the same
`select_kept` and `assemble` functions as the scheduler, with two fitting items
and no unconfirmed items. It does not simulate a host delivery or acknowledgement.
All request IDs, sessions, and lifecycle times are fixed in the producer.

From the repository root:

```sh
cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(ask_answer_notice_v1_vectors_match_real_store_and_renderer)'
UPDATE_ASK_ANSWER_NOTICE_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(ask_answer_notice_v1_vectors_match_real_store_and_renderer)'
(cd test-vectors/ask-answer-notice-v1 && shasum -a 256 -c SHA256SUMS)
```

Without the update variable, the test is read-only and compares every generated
file byte for byte, checks the checksum manifest, and rejects untested JSON
files in this directory. To change a notice, announce the change to MC, regenerate
using the update command, review the decoded text and checksums, and commit the
vectors together with the renderer or store change. The older
`ask-form-v1/answer-text.json` and `legacy-answer-text.json` pin only the answer
body; they remain separate and unchanged.
