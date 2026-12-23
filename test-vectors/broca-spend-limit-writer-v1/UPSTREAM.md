# Upstream: Model Runner

Model Runner produced this `spend-limit-writer-v1` set with its real store actor and
run loop. The payloads, README, and SHA256SUMS are pinned byte-for-byte.
SHA-256 of the producer's manifest: `6ba7ebde661c82f57d04b5614f196a5a4cfadbb2466b7b5072462199e9133bfd`.

Prefrontal does not read `session.head` for this: the `*.head.json` files'
`last_run_spend_limit` member (llm-runner 0.10.22) has no prefrontal reader, so the
head snapshots are pinned for reference only and no test decodes them. The reader
check covers the `run_status`, `run_result`, `control`, and `bus` files.
