# Core's copy of routing's concurrency-full samples

The samples cover routing concurrency refusals and retry hints. The
`replace-all-full` pair also covers the wait on a replacement seat.

The combined manifest SHA-256 is
`a4d2f52f87863771eac222ea382e15e6e1b16c372826c57eaf3289c9181ab816`.
Verify its members with `shasum -a 256 -c SHA256SUMS` in this directory.
`README.core.md` is local provenance and is not part of the manifest.

The `select` and `account-for` replies are Error-frame bodies, not successful
Response envelopes. The two `panel-*` replies are Response bodies: a panel
answer with fewer seats than requested and a `size_reduced` shortfall whose
causes carry `concurrency_full` and a cause-level `reset_at_ms`. Core's tests
pin that callers selecting a route wait until that reset and select again
instead of failing.

The `replace-all-full` reply is a successful `route.select_panel` replacement
response with `cause: no_candidate` and no seat. One candidate is at capacity;
the remaining exclusions do not prevent a wait on that candidate's reset.
