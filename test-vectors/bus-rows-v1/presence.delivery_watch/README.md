# Presence delivery watch samples

`presence.delivery_watch` mirrors `presence.delivery_get` with the same `kind`
and `ids` params and access checks: only an authenticated operator app route can
open it. The read remains available. These samples come from the serving
management handler, not a separately built frame.

Frames follow [app-read-watch-v1](../../app-read-watch-v1/README.md):

- `{"frame":"snapshot","digest":"<sha256>","body":<read answer>}` when
  the entire encoded frame is at most 196,608 bytes.
- `{"frame":"hint","digest":"<sha256>"}` otherwise. Fetch the answer with
  `presence.delivery_get` after receiving a hint.

The digest is the lowercase hexadecimal SHA-256 of the compact UTF-8 JSON read
answer, not of the enclosing frame. The first frame holds the current answer
(or its hint). Later frames require a changed answer and are separated by at
least one second. A change during that window is sent at its close, using the
answer current then, even if no further commit occurs. Changes to other ids or
kinds and commits leaving the answer unchanged send nothing.

`snapshot.json` holds the request, initial read and frame, and a later read and
frame after coalesced changes. Missing ids are omitted and repeated ids occur
only once, in request order. `hint.json` holds the encoded read sizes and frames
for an oversized initial answer and its later change. Its fixture descriptor
means one notice id containing 196,609 repetitions of `x`, first recorded with
`deliver: "desktop"` and `decided_at_ms: 1000`, then with `deliver: "phone"` and
`decided_at_ms: 2000`. The descriptor avoids embedding the large id in a sample.
There is no NATS subject or header for these management stream frames.

`SHA256SUMS` covers both JSON files. To regenerate them from the real handler,
run the following from the repository root. When generating on a build server,
copy `snapshot.json`, `hint.json` and `SHA256SUMS` from this directory back to the
local checkout before committing:

```sh
UPDATE_PRESENCE_DELIVERY_WATCH_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/presence_delivery_watch_vectors_follow_current_read_and_coalesce_at_window_close/)'
```

If the sample bytes change, also refresh their two entries in the parent
directory's `SHA256SUMS` from this directory's generated checksums.
