# Entorhinal whereabouts resync sample

`where-resync.json` pins the watch frame that requests a full residence read.
Its SHA-256 is
`11d3cdfe1a89a057b01c9ad6e09fa4d95e21c9a757099fae846be957195663fb`.

On a resync, the residence follower reads a full batch snapshot. The reader
test replays this resync frame and the full-read tests use hub verdicts from
[`agent-sessions-v1`](../agent-sessions-v1/) and [`hub-samples-v1`](../hub-samples-v1/).

`where-many-waiting-v2.json` is a byte-for-byte copy of Entorhinal's shared
`agent-waiting-v2/where-many.json`. Its SHA-256 is
`cb6598191c4de6252dbced5ff7c1ce51e9be3642b93a38d157948aca22abd992`.
The decoder test reads each raw reply to check the reason changes, import
failure detail, and omission when no module is waiting.
