# Queued-send promotion samples

These examples record the `session.promote` contract for Pi, OpenCode and
Claude Code. A runner can hold a legacy queue delivery behind an active turn
and promote it into an ordered `idle_start` delivery. An idle or first send
keeps its original run identity. A legacy record already handed to the host
keeps its previous `delivered` reply: retrying promotion does not resend it.

The samples distinguish a pending queue from a delivered one. Each host's
JSON groups the send, status and promotion response bodies from that scenario.
Verify the checked-in files with `shasum -a 256 -c SHA256SUMS` here. From the
repository root, rerun the consumer pin tests with:

```sh
cargo nextest run --locked -p prefrontal-base --lib -E 'test(send_promote_v2_recorded_bytes_are_pinned)'
```
