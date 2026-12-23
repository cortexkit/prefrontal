# `agent.open_work` app read samples

The paired or local development app can read an Alfonso's unfinished delegated
work with `agent.open_work {agentId}`. An existing Alfonso with no work returns
an empty list. An unknown ID returns `agent_not_found`. The result includes up
to the newest 50 items, with `total` counting all matching items. These samples
capture the empty reply, all seven kinds in newest-first order, and the unknown
agent refusal through the real management handler.

To regenerate the samples and their SHA-256 pins from the repository root:

```sh
UPDATE_AGENT_OPEN_WORK_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins \
  -E 'test(=agent_details_vectors::agent_open_work_vectors_match_real_handler)'
```

Omit the environment variable to verify the captures instead. On a read-only
checkout, set `WORK_ROW_VECTORS_OUTPUT` to a writable directory and copy the
generated `agent-open-work-v1/` files back.
