# Synapse knowhow-ranking samples (2026-11-26)

Real wire bytes, recorded on a Mac against a running Synapse
module (build `2ca7525f99d9`, wire 0.37.2) with `subc_call`. Each
`requests/<name>.json` holds `{method, params}`, and `replies/<name>.json`
holds the module's reply exactly as printed: `{"result": ...}`. Request text
is synthetic.

| Name | Method | Shows |
|---|---|---|
| `models-list` | `models.list` | Lane rows with `serving_admission`, `fingerprints[]`, `self_check`, `state`; `table_epoch` is top-level, not per row. |
| `embed-query` | `embed.query` | A Qwen3 query with the `Instruct: …\nQuery: …` prefix on the Neural Engine lane: `dims` 1024, `fingerprint` `5f7ac7cd…`, `table_epoch` 2. |
| `embed-batch-ok` | `embed.batch` | Three documents, sent plain. Rows are `{id, vector, content_sha256, submitted_sha256}`; key them by `id`. |
| `embed-batch` | `embed.batch` | The same three plus one 9,002-token item. **The whole inline batch is refused** with `sequence_too_long` (`class: permanent`, `details.item_id`, `max_tokens`, `tokens`). No item is embedded, so check lengths or split before sending. |
| `rerank-score` | `rerank.score` | A query and five candidates on the Metal reranker. `scores` are 0–1 in request order; `real_token_counts` lists the query first, then each candidate. |

Notes for readers:
- A refusal arrives inside `result` as `result.error` with `code`, `class`,
  `message`, `details` and `safe_to_retry_same_request`; it is not a channel error.
- `models.list` lists only lanes installed on that Mac. Another machine
  may show `-metal`, `-cuda` or `-vulkan` lanes instead, each with its own
  fingerprint. Vectors from different lanes are not comparable.
- The Metal Qwen3 lane (`qwen3-embedding-0.6b-metal`) is installed there too,
  but AFT and Magic Context use the Neural Engine lane.
