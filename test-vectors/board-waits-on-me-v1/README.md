# `board.waits_on_me` v1

Basal can declare `{"module":"prefrontal","op":"board.waits_on_me"}` in a flow manifest's `ops`. Unlike `board.read`, this query has no `audience` or target selector: it returns individual open board items, not boards. Only Basal can call it, on a connection the daemon has stamped with the flow install and the instance's agent. The request body's nested `stamp` repeats that identity; it does not choose the agent.

Each JSON file pairs a management `request` with the `reply` returned by prefrontal's flow request handler. `item-wait.json` shows an `item:<agent_id>/<item_id>` match, `peer-wait.json` adds both registry-name and registry-ID matches, and `empty.json` shows no matches. `no-agent.json` shows the refusal when a workspace (or global) run has no stamped agent.

Each item contains the waiting board owner's `agent_id` and registry `name`, its `lane_title`, the `item_id` and `text`, the stored `wait_ref`, the board's `eta_ms` (or `null`), and `waited_ms`, the elapsed milliseconds since the wait began. Done items and retired lanes are excluded. No other board fields are returned.

Paging is by item, even within one lane. `limit` defaults to 16 and accepts 1–16; compact JSON pages stay below 256 KiB. Use the opaque `next_cursor` from `page-1.json` unchanged, as in `page-2.json`. `next_cursor: null` ends the scan. Each page reads the current boards; the cursor does not freeze a snapshot across requests.

The test checks the sample bytes and `SHA256SUMS`. To regenerate them:

```sh
UPDATE_BOARD_WAITS_ON_ME_VECTORS=1 cargo nextest run -p prefrontal-base --lib -E 'test(board_waits_on_me_projects_open_waits_and_captures_live_vectors)'
```
