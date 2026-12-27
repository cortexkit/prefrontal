# Connected Devices fleet-share relay recording

Callosum (Connected Devices) recorded `cases.json` with two real daemons and
synthetic IDs, using Prefrontal's `fleet-share-v1` bodies as payloads. The file is
copied unchanged from `test-vectors/fleet-share-relay-v2/cases.json` in Callosum:

- Tag: `fleet-share-relay-v2.0`
- Commit: `026915702e44dcab5eeb10e309be4baae2f76c4e`
- SHA-256: `abfdcccb9daa1a20320e525316575a03e10dd56fb215498b7f46e70cc488711a`

The Prefrontal tests use the recorded bind facts to check admission and replay
the replies and refusals through the fleet-share client. The refusals of Connected
Devices carry their causes (`error.detail.causes`) since version 2.
