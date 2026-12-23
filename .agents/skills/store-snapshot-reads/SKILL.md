---
name: Reading prefrontal store snapshots
description: How to inspect data in prefrontal's store or in routing's own module store (frozen LLM payloads, campaign rounds, routing decisions) from a placed SQLite backup without touching the live store, and the tables that answer the common questions.
keywords: store.db, sqlite, backup, immutable, llm_attempt, send_payload_json, spec_round, campaign, model_route_decisions, manager_task, snapshot, read-only
---

# Reading prefrontal store snapshots

Use this when a brief says "re-render the frozen payload", "measure on the live store", or
"check the decision ledger". The live stores are single-writer files owned by the daemons;
a mason never opens them.

## Input

Supply an explicitly selected fixture database or an authorized SQLite backup. Open it read-only; never point these queries at a running service’s database.

## Tables that answer the common questions

| Question | Table and columns |
|---|---|
| What was sent to a model, verbatim | `llm_attempt`: `send_payload_json` (`system`, `prompt`, `tools`, `model`), `model_key`, `phase` (`gather`, `fanout`, `merge`, `synthesize`), `round`, `consult_id`, `usage_json` |
| One campaign's rounds and what the fold accepted | `spec_round`: `accepted_sections_json`, `findings_json`; `campaign`: `spec_document_json`, `spec_rounds_used`, `holding_reason`, `refired_from` |
| The draft as fired | `spec_draft_snapshot` |
| Owner answers and convergence decisions | `spec_decision` (append-only) |
| Why a model was picked (routing store) | `model_route_decisions`: `selected_route_key`, `explanation_json`, `rejected_json` (12 rows kept, runtime walls first), `quota_signal_json` |
| Route walls and failure streaks (routing store) | `model_route_state`: `cooldown_until`, `quota_exhausted_until`, `failure_backoff_until`, `last_error` |
| A worker task's lifecycle | `manager_task` (`task_state`, `progress_json`, `worktree_json`), `manager_task_result` |
| Work items and executions | `work_items`, `work_item_executions`, `work_settlement_saga` |

Timestamps are epoch milliseconds: `datetime(col/1000,'unixepoch')`.

## Discipline

- Cite the row you measured (`attempt_id`, `consult_id`, round) next to every number.
- Payload sizes are bytes; estimate tokens at 3.6 and 3.2 chars/token and say which.
- A snapshot is a moment: state the backup's mtime when a claim depends on recency.
