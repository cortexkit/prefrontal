# work.unsettled v1

`work.unsettled` lists delivered work items that have not been settled. Basal's
board-hygiene flows use it to nudge owners and set their own age threshold.

These files are captured by
`work_unsettled::tests::work_unsettled_vectors_match_live_replies` in
`crates/prefrontal-base`. Each scenario runs against a fresh store with a live
head, `ag_owner` at session `ses_owner`. The agent-stamped scenario also has a
delivery from `ag_other`.

## Request

`{stamp: {flow_id, flow_version, code_hash}, cursor?}`, the same stamp
`board.read` uses, sent by the daemon-attested `reserved:basal` carrier. Unknown
fields are refused. When prefrontal owns approvals, it admits the call only when:

- the stamp names an active install whose approved code hash matches;
- the approved audience is `{"kind":"global"}` (the reply spans every head's
  work, so an agent or workspace audience, a flow with no audience, and every
  package instance is refused with `work_unsettled_audience_not_global`);
- the approved manifest lists `{"module":"prefrontal-core","op":"work.unsettled"}`
  in `ops` (otherwise `work_unsettled_not_granted`).

When Basal owns approvals, it checks the approved manifest and audience before
calling. Prefrontal checks the daemon-stamped flow identity and revocations. The
request stamp can also carry `flow_install_id` and, for an agent-stamped route,
must echo the route's `agent_id`. The daemon-bound route determines the agent;
the request body cannot select another one.

Other refusals: `sink_principal_refused` (not `reserved:basal`),
`sink_flow_not_installed` (unknown, unapproved or revoked stamp),
`sink_flow_hash_mismatch`, and `sink_item_invalid` (a malformed body or a cursor
that `work.unsettled` did not return).

## Reply

`{items: [...], next_cursor?}` with at most 200 items. Pass `next_cursor` back
as `cursor` for the next page; it is absent on the last page. Each item:

- `agent_id`: the live head agent that owns the session that launched the
  worker, or `null` when no single live head holds that session any more.
- `item_id`, `title`.
- `delivery`: the value `work(action="list", waiting=true)` prints:
  `unmerged`, `merged`, `none` or `unknown` (no Git facts were available, for
  example because the repository is gone or the time allowed for reading Git ran out). Prefrontal does
  not emit `error` today; a reader should still accept it.
- `merged_ref`: the integration ref containing the delivery, only when
  `delivery` is `merged`.
- `delivered_at_ms`: when the execution ended; the waiting list's age is
  measured from it.
- `campaign_id`: present for campaign items only.
- `blocks`: campaign items with a `blocks` dependency on this item that are
  neither done nor cancelled, as `{item_id, title}`, ordered by `item_id`.

`merged_at_ms` is never sent: prefrontal does not record when a delivery was first
seen contained in the integration ref.

Within a page, items follow the waiting list's order (unmerged first, then
failures, merged, and the rest, each oldest first); pages advance by delivery
time. With local approvals or a Basal route with no agent, the results span
every head's work. With an agent-stamped Basal route, only items with a live
owner matching that agent are returned. The filter runs after page selection,
so even an empty page can have a `next_cursor`.

## Files

- `request-global.json`: an accepted request from a global-audience flow.
- `request-agent-stamped.json`, `reply-agent-stamped.json`: a daemon-stamped
  Basal run for `ag_owner` that lists its delivery but not the other head's.
- `reply-merged-blocked.json`: a merged campaign slice whose next slice still
  waits on it. A done dependent and a worker that never delivered are not listed.
- `reply-unmerged.json`: a standalone delivery whose branch is not merged.
- `reply-empty.json`: nothing to settle.
- `reply-page-1.json`, `request-page-2.json`, `reply-page-2.json`: 201 delivered
  items without Git facts, read as a full page of 200 and a last page of one.
- `request-non-global.json`, `refusal-non-global.json`: a workspace-audience
  flow that declares the op.
- `request-unknown-stamp.json`, `refusal-unknown-stamp.json`: a stamp naming no
  approved install.
- `SHA256SUMS`: hashes of every JSON file above (UTF-8, trailing newline).

Refusals are `{code, message}`, the error body on the wire.

To recapture, run:

```
UPDATE_WORK_UNSETTLED_VECTORS=1 cargo nextest run -p prefrontal-base --lib -E 'test(work_unsettled_vectors_match_live_replies)'
```

The ordinary test compares every reply and hash without writing.
