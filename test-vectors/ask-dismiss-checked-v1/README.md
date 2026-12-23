# Checked Dismiss, v1

`ask.resolve_user_ask_checked` dismisses a question like `ask.resolve_user_ask`, but only at the revision the app showed. Send that revision as `expectedRevision`; a question with no `revision` member is at revision 1. If the asking Fonso changed the question since, the Dismiss is refused with `ask_revised` and the current question, and nothing changes. A computer whose Agent Coordination predates this operation refuses it as an unknown method, so a changed question is never dismissed by mistake.

## Wire

- `ask.resolve_user_ask_checked` takes the params of `ask.resolve_user_ask` (`requestID`, optional `resolution`, optional `at`) plus a required `expectedRevision`, a positive integer.
- A missing, `null`, zero, negative, fractional or string `expectedRevision` is refused with `invalid_request` before the question is read.
- A stale revision on an open question returns `{"ok": false, "code": "ask_revised", "request": <current question>, "error": <text>}`, the same shape `ask.persist_answer` returns for a stale revision. Nothing is written.
- At the current revision the reply, and every other outcome (`not_found`, `not_user_ask`, `already_answered`, `already_resolved`), is the one `ask.resolve_user_ask` returns. A question that is already closed reports how it closed, whatever revision is named.
- Paired Desktops and phones reach it through Callosum under the same device access as `ask.resolve_user_ask` ("Close a question", in the Questions group).
- `ask.resolve_user_ask` is unchanged and still ignores `expectedRevision`.

## Samples

- `never-edited-list.json`: `ask.list_pending_for_user` listing a question that was never edited; the row has no `revision` member.
- `never-edited-read.json`: `ask.get` of the same question, also without `revision`.
- `dismiss-never-edited-at-1.json`: that question dismissed with `expectedRevision: 1`.
- `refused-missing.json`, `refused-null.json`, `refused-zero.json`: Dismisses of a revision-2 question without a usable `expectedRevision`; each is refused with `invalid_request` and the question is unchanged.
- `dismiss-stale-refused.json`: a Dismiss at revision 1 after the agent revised the question to revision 2, refused with `ask_revised` and the current question.
- `read-after-stale.json`: `ask.get` after that refusal; the question is still open at revision 2, unanswered and not dismissed.
- `dismiss-revised-at-2.json`: the revised question dismissed at revision 2.
- `answer-two-photos-expected-revision.json`: an ordinary `ask.persist_answer` with an ordered pair of uploaded photos and an explicit `expectedRevision: 1`, beside `test-vectors/ask-attachments-v1/answer-two-photos.json`.

Every call goes through the real management handler on an attested paired-phone route (`page_bundle_wire_tests::ask_dismiss_checked::ask_dismiss_checked_vectors_match_real_handler`). Question ids are synthetic. The asking session and agent ids, upload ids, artifact ids and the store incarnation in the list's `asOf` are replaced by angle-bracketed markers. Times are fixed. `SHA256SUMS` covers every JSON file.

## Reproduce

Regenerate from the repository root:

```sh
UPDATE_ASK_DISMISS_CHECKED_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/ask_dismiss_checked_vectors_match_real_handler/)'
```

On a build server with a read-only checkout, set `ASK_DISMISS_CHECKED_VECTOR_OUTPUT` to a writable directory and copy the files back. Without `UPDATE_ASK_DISMISS_CHECKED_VECTORS` the same test compares every sample and `SHA256SUMS` byte for byte.
