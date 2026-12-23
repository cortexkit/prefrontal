# `awaited_work.approvals` / `awaited_work.approvals_watch`

`read.json` records two independent reads, empty and populated. `watch.json`
records notices from one watch. Both come from the management handler in
`phone_watch::tests::awaited_work_approvals`.

| Watch `seq` | Store change |
| --- | --- |
| 1 | Watch opens with no approvals |
| 2 | Head opens a job with a card |
| 3 | Same job gets a new card; progress with the old card did not send a frame |
| 4 | Progress clears the card; the job is still open but no longer listed |
| 5–6 | Head and worker open jobs in the same main chat |
| 7 | Head job finishes |
| 8 | Main chat changes harness and session; worker job follows it |
| 9 | Head has no current chat; `chat` is omitted |
| 10 | Another worker job has no work-item link; `workItemId` is omitted |
| 11–12 | Modules disappear, removing their jobs |

To regenerate, run `UPDATE_AWAITED_WORK_APPROVAL_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(=phone_watch::tests::awaited_work_approvals::awaited_work_approvals_watch_records_full_lists_in_order)'`. Return both JSON files from the build server when generating them outside the checkout, then update `SHA256SUMS` for the JSON files.
