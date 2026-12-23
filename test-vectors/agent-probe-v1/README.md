# Agent probe samples, version 1

These synthetic examples are produced by the real operator handlers. Each sample
shows a probe head and a normal head side by side. The optional `probe` field is
`true` only for a probe; a normal head omits it. Fleet watch patches carry
`probe: null` when a head stops being a probe.

- `agent-list.json`: the `agent.list` response.
- `fleet-rows.json`: the `agents` rows from `fleet.status` (without its token).
- `agent-details.json`: the `agent.details` replies for the same two heads.

To regenerate from the repository root:

```sh
UPDATE_AGENT_PROBE_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins \
  -E 'test(=phone_watch::tests::agent_probe_vectors_and_fleet_watch)'
```

Without `UPDATE_AGENT_PROBE_VECTORS`, the test compares each sample and `SHA256SUMS`
byte for byte and checks the watch patches in both directions.
