# Entorhinal dependency update reader check

These directories are byte-for-byte copies of recordings supplied from
Entorhinal commit `fee31f10`. Each includes the producer's `SHA256SUMS`.
The installed recording's `dependency-updates.json` SHA-256 is
`5e5e1d63d8045b951d572ccae1a29a54b2a03b15e532efd4b2161c66473221be`;
its `SHA256SUMS` SHA-256 is
`c2da1643b8160a8db6ac595fce4da8080ee5916b4472afbe78882ddb7d12d8f0`.
The review recording's `dependency-flow-update.json` SHA-256 is
`4a4c3cde1119600932bac39415906528e373173c1a2d64a561082318d7e03bd0`;
its `SHA256SUMS` SHA-256 is
`3b4187c206d67f41af8c723becc3a0d2f31fa9343445a7a5cd649e2ad15ff443`.

## Reader findings

- `catalog_consumer/installed_flows.rs` is the production
  `catalog.installed` reader. It ignores `update` and `selected` on all rows,
  filters to flows with `here: "active"`, and prefers pinned rows when active
  versions share a name. The dependency sample has `here: "unknown"`, so it
  is absent from the real recorded projection. The reader test also makes that
  row active and explicitly non-selected to check it remains listed with its
  installed version, with or without the update offer.
- The configuration page displays the installed-flow projection. Persona flow
  lists instead read installed persona revision manifests, not
  `catalog.installed` rows.
- Prefrontal does not call `catalog.review_prepare` or decode its flow update
  reply. The review recording is pinned as data, not replayed as a hire reply.
  Proposal and person hires call `catalog.hire_prepare` and share the strict
  `agent_hire/catalog/review.rs` v2 decoder, which expects a persona add and
  hire-specific fields. The flow update review is not a valid hire reply;
  its rejection by that decoder does not establish a reachable failure. This
  recording does not establish what a future hire reply containing updated
  dependencies would do.
