# Flow version changed v1

Samples for the `flow-version-changed-v1` wire contract. These captures use the
production outbox publisher against JetStream, then fetch the exact body bytes
and refill page through the prefrontal management ops. Synthetic install ids
and a fixed clock make the bytes deterministic.

- `active-event.json` and `revoked-event.json`: notices with an empty payload; each
  notice's body is fetched separately with `events_get`.
- `active-events-get.json` and `revoked-events-get.json`: matching claims, with
  `reply.body` carrying the exact JSON string that the notice digest covers.
- `refill.json`: the first and last page of the revocation listing.

Regenerate with the repository's pinned `nats-server` on `PATH`:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test module_events flow_version_changed_v1_matches_tagged_vectors
```

The same command without `BASAL_WRITE_VECTORS` checks bytes and `SHA256SUMS`.
