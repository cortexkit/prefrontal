# `awaited_work.approvals` / `awaited_work.approvals_watch` v1.1: waiting card

These samples extend [awaited work approvals v1](../awaited-work-approvals-v1/README.md).
The v1 files are unchanged and remain valid. Handler behavior and all handler
text are unchanged.

One Voice and Media job waiting on a spending approval, recorded through the
real management handler in
`phone_watch::tests::awaited_work_approvals::awaited_work_approvals_waiting_card_records_v1_1`
with the same fixture as v1. All ids are synthetic placeholders: `agent-a`
and friends come from the shared fixture, and the card id is a placeholder
elicitation id (`el_…`), not a real card.

| Stage | What happened | `read.json` reply | `watch.json` frame |
| --- | --- | --- | --- |
| 1. Waiting, card not filed | The job opens without a `card_id` | `rows: []` | `seq` 1, `rows: []`: the opening snapshot (opening a card-less job emits no new frame) |
| 2. Card filed | `progress` files the spending-approval card | One row with `cardId` `el_sample_spending_01` | `seq` 2, the same row |
| 3. Card declined | The module finishes the job as `failed`; finishing clears the card | `rows: []` | `seq` 3, `rows: []` |

## Join fields for apps

Join a tool call or job to its approval card on `job.module` plus `job.key`
(`media-a` and `voice-media-job` here). While a card is filed, the row also
carries `cardId` (the card's elicitation id), `label`, `agentId`, `chat`
(`harness` plus `session` while the owner has a current chat) and `from`
(`head`, or `worker` with `taskId` and `workItemId` when linked). A waiting
job with no filed card, and a job whose card is gone after a decline, have
no row: treat a missing row as "no card to show".

## Provenance and regeneration

`read.json` records one `awaited_work.approvals` read per stage. `watch.json`
records one `awaited_work.approvals_watch` frame per stage: the watch emits
only when the row set changes, so stage 1 is the opening empty snapshot.
`SHA256SUMS` pins the JSON bytes.

To regenerate, run `UPDATE_AWAITED_WORK_APPROVAL_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(=phone_watch::tests::awaited_work_approvals::awaited_work_approvals_waiting_card_records_v1_1)'`. Return both JSON files from the build server when generating them outside the checkout, then update `SHA256SUMS` for the JSON files.
