# Ask thread and revision delivery, v1

These captures come from the real `ask.get` management handler and
`ask.watch_pending_for_user` stream handler. All identities and content are
synthetic placeholders. The producer is
`phone_watch::tests::ask_thread_deliver_vectors_capture_entry_and_revision_decisions`
in `crates/prefrontal-core-module/src/ask_thread_deliver_vectors_tests.rs`.

## Optional fields

Each agent clarification entry can carry `deliver: "desktop" | "phone" | "none"`.
It belongs to that entry, not to the latest entry or to the ask as a whole.
An absent field means no push decision has been recorded for the entry yet.
Person-authored entries never receive it. Entries remain in append order; their
zero-based thread index identifies them internally, including when two entries
have the same timestamp.

An ask can carry `revisionDeliver: {revision, deliver}`. Compare its revision
with the ask's current `revision` (an absent current revision means revision 1).
The decision is stamped for creation and form follow-up Delivery pushes.
In-place edits do not push and therefore never get a new decision. A later edit
keeps the earlier `revisionDeliver`, still naming the revision it decided.
Clarification pushes do not change `revisionDeliver`.

Both additions are optional and omitted rather than null before any decision.
The existing top-level `deliver` retains its previous behavior: each ask push
decision overwrites it. Older readers may ignore the new fields. Desktop
notification consumers should use the decision on the entry or matching revision
rather than attributing the top-level decision to every update.

## Files

Every JSON file contains a real `get` reply and its corresponding
`watch_pending_for_user` change frame. The watch omits reminder bookkeeping,
as it did before these additions.

- `reply-undecided.json`: a person entry and two same-timestamp agent entries;
  neither agent entry has a decision yet.
- `reply-phone.json`: the second agent entry has `deliver: "phone"`, while the
  earlier agent entry remains undecided. The top-level `deliver` was already
  `phone`; recording the entry decision alone still advances the watch.
- `reply-desktop.json`: the earlier entry is decided later and receives
  `deliver: "desktop"`; the second entry retains its own `phone` decision.
  The person entry has no `deliver`, and no `revisionDeliver` is invented.
- `revision-desktop.json`: form follow-up revision 2 is decided `desktop`, even
  though the top-level `deliver` was already `desktop`.
- `revision-undecided.json`: a later in-place edit raises the form revision to 3
  without a push. `revisionDeliver` still names revision 2 and `desktop`.

The producer records synthetic decisions through the same store transaction used
by runtime push decisions, using the identities captured by the real push
planner. The separate library regression
`manager_runtime::push_payload_manager_tests::ask_push_presence_decisions_follow_captured_entries_and_revisions`
exercises the actual presence call and manager push path for desktop, phone and
inline (`none`) routing, including delayed entry and revision pushes.

The captures normalize timestamps to `1700000000000`, process incarnation to
32 zeroes, and watch/read counters to null using the existing phone-watch vector
normalizers. Counter advancement is asserted before normalization. Other served
fields are compared byte for byte. `SHA256SUMS` pins every generated JSON file.

## Reproduce

From the repository root, verify without any update flags:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/^phone_watch::tests::ask_thread_deliver_vectors_capture_entry_and_revision_decisions$/)'
```

To regenerate writable files, use the same command with
`UPDATE_ASK_THREAD_DELIVER_VECTORS=1`. When the build server cannot rewrite
tracked samples, use `PRINT_ASK_THREAD_DELIVER_VECTORS=1` instead; each
`ASK_THREAD_DELIVER_VECTOR <filename> <json>` line contains the real capture.
Pretty-print that JSON with a final newline, then recompute the sorted checksum
manifest and verify again without either flag. No fixture data should be written
by hand.

Verify checksums from this directory with `shasum -a 256 -c SHA256SUMS`.
