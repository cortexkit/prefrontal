# Local AI Engine inline budget: live replies (5 Dec 2026, build 6d8ee77f)

Recorded from the live module with `subc_call`.

- `models-list.json`: the full `models.list` reply. Every embed and rerank row carries `inline_budget: {max_items, max_tokens}` (64 / 8,192 here). `max_tokens` applies to the whole request, not to a single input. An `embed.batch` over either limit becomes a job, and needs a `request_key`. A `rerank.score` over either limit is refused with `request_too_large`.
- `rerank-score-request-too-large-tokens.json`: over the token budget. `details` is `{candidates, max_candidates, max_tokens, tokens}`, class permanent, with no `retry_after_ms`.
- `rerank-score-request-too-large-candidates.json`: over the candidate cap. `details` has no `tokens`, because nothing was tokenized.
- `rerank-score-ok.json`: a scored call. `real_token_counts` is `[query, candidate_1, …]`, each text's own tokens. On `gte-reranker-modernbert-base-metal`, the budget total is the sum over i of (query + candidate_i + 3).
