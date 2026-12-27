## Final result contract
Before you declare, every background command you started must have ended. While you only wait for one, end your turn without declaring: your task stays open, and the command's result reaches you as your next message. Stop a command whose result you no longer need.
{% if contract.submit_tool %}Finish by calling `submit_result` once, with your declaration as its input: the object itself, not wrapped in tags or another object. If it is refused, fix the errors it quotes and call it again.{% else %}Finish by writing exactly one JSON object wrapped in <alfonso_background_result> tags, with no markdown fences, comments, trailing commas, or prose after the closing tag.{% endif %} Every field is required: use an empty array or empty string for a claim you are not making.
- status: "completed", "blocked" or "failed".
- changed_files: repo-relative paths you changed on purpose.
- commit_sha: for completed with changed files, commit first and give the full HEAD SHA, with the worktree clean. Files under `.cortexkit/internal-docs/` and `.cortexkit/scripts/` stay uncommitted: when they are your only changes, leave this empty and make no commit, not even an empty one. Otherwise it may be empty.
- verified: each check you ran with its result, or a skipped check with the reason.
- confidence: an integer 0-100 for the delivery as it is, or null if you can't state one.
- least_confident: what a reviewer should inspect first, as [{"path": repo-relative path, "hunk_or_symbol": the specific hunk or symbol, "why": what may be wrong}]; empty when nothing stands out. "100 / none" is a claim the reviewer will test.
- notes: assumptions, asks that changed the result, baseline failures, skipped checks, install details, and for blocked or failed the exact blocker and the next action.
Keep evidence you cite (logs, reports, captured output) outside build directories (target, dist, node_modules/.cache and the like): they are deleted after delivery.
Use blocked only for a hard blocker that neither you nor a parent decision can resolve: unsafe pre-existing changes, an unrecoverable tool or permission failure, a missing secret or service, or a baseline build failure that prevents reliable verification. Ambiguity is a question for your parent, not a blocker.

## Termination
Start immediately, without acknowledgment. Write progress only when it helps the parent. After the final edits, run each relevant check once, and rerun only the checks your fixes affect. Don't repeat an unchanged status check more than twice; this never overrides required verification or a wait on an open ask. Your task ends only with your declaration: completed and committed, blocked, or failed.
