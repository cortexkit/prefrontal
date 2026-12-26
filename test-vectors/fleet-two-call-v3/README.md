# fleet-two-call-v3

Producers: **Entorhinal** and **prefrontal-core**. Consumers: the phone and desktop
fleet views. Contract: [fleet-two-call.md](../../docs/contracts/fleet-two-call.md).

## Cutover from v2

Core now serves `fleet.status`, not `agent.fleet_residence`. There is no alias.
Rows keep the previous residence, board, ask and activity shapes; `work` adds
`campaigns` alongside `masons`, `sidekicks` and `consults`. Core's token is now
`<process epoch>:<view version>`, not a hash of the projected rows. A current
token returns only `{token, unchanged: true}`. A process restart invalidates it.
The request files use the new method and the captured token.

The core cutover does not change the identity request or reply shapes.
The identity replies use synthetic project roots, also carried in the joined
vectors.

## Contents and provenance

- `core-served.json`: full, unchanged, invalid-request and unactivated-registry
  replies from the real `FleetView::read`. The Rust exporter in
  `crates/prefrontal-runtime-tests/tests/it/fleet_contract_vectors.rs` seeds the
  integration fixture, cuts to the identity replica, activates it, and builds a
  view with busy, idle and unknown activity. Board status and a live lane,
  running work and attributed asks come from the real store projections.
- `entorhinal-served.json`: identity full/unchanged/refusal replies, agent list
  and avatar reads from the prior handler export. Identity and core have
  independent token domains.
- `join.json`: both exact full replies plus results recorded from a client's join
  and join cache. Identity is the left side:
  dormant `…1` has a null residence; identity-only `…2` has no residence field;
  `…3` is active and busy; `…4` is active and idle. Residence state does not
  report the person's Sleep hold; see `dnd_layers` and `dnd_until_ms`. Core-only
  `…5` is dropped.
  Duplicate cases refuse; a failed half retains a warm complete join and refuses
  a cold join. State labels are annotations, not joined wire fields.
- `request.*.json`: complete route method envelopes.
- `SHA256SUMS`: exact bytes of the README, replies and exporter files.

Captured core epochs are deliberately not normalized. The Rust parity test
compares rows and refusals, and checks full/unchanged token equality within the
same view rather than pinning a random process nonce. Avatar fingerprints,
optional versions and sparse ordered avatar-read results retain v2's meaning.

## Regeneration

From the worktree root, serialize Cargo commands and run the exporter on Linux:

```sh
mkdir -p fleet-vector-out
FLEET_VECTOR_OUTPUT="$PWD/fleet-vector-out/core-served.json" \
  cargo nextest run -p prefrontal-runtime-tests --test it --run-ignored only \
  -E 'test(=fleet_contract_vectors::export_contract_vectors)' --success-output immediate
```

Request `fleet-vector-out/core-served.json` as a returned path on a remote run.
Copy the result to `test-vectors/fleet-two-call-v3/core-served.json`. If
refreshing `join.json`, use the exact full replies from `core-served.json` and
`entorhinal-served.json` as the join inputs.

Copy the exported unchanged request token into
`request.fleet-status-unchanged.json`. Refresh each listed SHA256SUMS digest from
the actual published file bytes. Verify with:

```sh
cargo nextest run -p prefrontal-core-module --test it -E 'test(/^fleet_contract_vectors::/)'
(cd test-vectors/fleet-two-call-v3 && shasum -a 256 -c SHA256SUMS)
```

## Optional DND status fields

Core `fleet.status` rows additionally carry `dnd_until_ms` and `dnd_layers` when
committed DND applies to a head. Both are absent when empty or unset; these no-DND
JSON captures remain byte-identical. The held view's change token includes both
fields. DND-specific full-read and watch-patch captures are in
`../fleet-status-v1/` and `../phone-watch-v1/fleet.status_watch/`.
