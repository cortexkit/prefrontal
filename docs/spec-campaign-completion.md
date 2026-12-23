# Spec campaign completion and owner verification

A minted `:e` epic is a container, not a runnable worker. Core completes the
epic and its consult/campaign controller together when every campaign-owned
child is done. This happens in the final slice settlement or owner stamp
transaction, and dispatch recovery repairs successful graphs left open by an
older core. Standalone children are not campaign members and cannot block or
count toward completion. Cancelled campaign children are not successful
verification: explicit cancellation waivers remain necessary for a manual
`close_epic`.

R1 graphs have implementation slices only. R2/R3 can also contain `:sNv`
verification leaves. A ready verifier is **owner work**, not a queued Mason:
audit the merged diff and durably triage every finding, then call
`work(action="stamp", id="wi:<campaign>:<revision>:sNv", merged_ref="<recorded 40-hex SHA>")`.
Slice settlement records the merge SHA on the verifier but does not certify
that the owner performed this audit. Compact scoped lists mark open Verify
entries. Settlement replies, campaign detail and stalled-controller digests
provide the stamp instruction.
After the last obligation is stamped, no separate epic-close command is needed.
