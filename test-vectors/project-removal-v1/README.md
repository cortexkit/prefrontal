Project removal, v1. These samples come from the serving management handler using a disposable store and synthetic runner ids, revisions, receipts and replies.

- `review.json`: A project has quick-session and worker chats. One running quick session, one worker awaiting review and one chat on a runner without `release_expect` are held.
- `review-empty.json`: A project has no chats on this computer.
- `review-refusals.json`: A request without a project id and a request without an operator-app route.
- `status-pending.json`: A receipt was accepted and its chats aren't released yet because the runner can't be reached.
- `status-done.json`: The same removal once done. In each group one chat was deleted. One chat received a message after the review, and one is running again; both were kept.
- `status-other-computer.json`: The receipt names Agent Coordination only for another computer.
- `status-not-reviewed-here.json`: The receipt's digest isn't a review this computer made.
- `status-review-mismatch.json`: A selected group isn't in the reviewed groups, so nothing is deleted.
- `status-review-expired.json`: The receipt arrived after the review expired.
- `status-no-receipt.json`: This computer hasn't read a receipt with this removal id.
- `status-refusals.json`: A request without a removal id and a request without an operator-app route.
- `deleted-chats-known.json`: Chat Views reads a completed quick-session group and a pending worker group. The changed quick session is omitted. `deleted` means the reviewed chat was ended and released; the runner's erase may still be running. `already_gone` means the runner answered the release as `absent`.
- `deleted-chats-verdict.json`: A group wasn't in the review, so its reply has a verdict and no chats.
- `deleted-chats-no-receipt.json`: Chat Views asks for a removal with no receipt on this computer.
- `deleted-chats-refusals.json`: Requests from callers other than the local Chat Views module, and local Chat Views requests with invalid parameters.

To verify the samples:

```sh
cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(/project_removal/)'
```

To regenerate, set `UPDATE_PROJECT_REMOVAL_VECTORS=1` and add `--test-threads 1`, so the last test to finish lists every sample in `SHA256SUMS`. For a read-only checkout, set `PROJECT_REMOVAL_VECTOR_OUT` to an absolute writable parent directory; the recorder writes to its `project-removal-v1` subfolder.
