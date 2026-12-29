# Ask open again v1

These exchanges use the real desktop operator route. They cover reopening
after an answer, a dismissal by the person or by the asker, or silence;
keeping a closed question for later; and opening a fresh form round without
changing the earlier round. `get-closed.json` and `closed-list.json` show the
answered question before reopening; `get-reopened.json` and `pending-list.json`
show it after. The closed-list sample retains just that row from `agent.details`.
`get-reopened-by-asker.json` and `list-reopened-by-asker.json` show a question
the Fonso opened again itself. The pending-list exchange retains just that
question. `previous.reopened_by` names who brought the question back (`person`
or `asker`); `previous.reopened_at_ms` records when, separate from when the
previous outcome happened (`previous.at_ms`).

An app should always send the revision it displayed: `revision` when reopening
or keeping for later, and `expectedRevision` when answering or dismissing with
`ask.resolve_user_ask_checked`. Only a named revision lets the server distinguish
a late action on the old question. Plain answers without `expectedRevision`
and the unchecked dismissal remain accepted for older clients. Forms already
require `expectedRevision`.

The recorder substitutes readable placeholders for generated route identities,
timestamps and the `asOf` fields that identify the watch stream and position.
Fixed timestamps for the original outcomes
remain numbers. `SHA256SUMS` records the resulting sample bytes.

To regenerate:

```sh
UPDATE_ASK_OPEN_AGAIN_VECTORS=1 cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --bins -E 'test(=ask_operator::open_again_tests::ask_open_again_vectors_match_real_handler)'
```
