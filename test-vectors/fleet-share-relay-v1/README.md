# Connected Devices fleet-share relay recording

Callosum (Connected Devices) recorded `cases.json` with two real daemons and
synthetic IDs, using Prefrontal's `fleet-share-v1` bodies as payloads. The file is
copied unchanged from `test-vectors/fleet-share-relay-v1/cases.json` in Callosum:

- Tag: `fleet-share-relay-v1.0`
- Commit: `b1b4b4592e507d34865eeeaf017d1ece1aa1f92b`
- SHA-256: `75f15190b8f2f1ac748050b791c9f4e3fca32f2b069123cc6bf2c0714c7ee59a`

The Prefrontal tests use the recorded bind facts to check admission and replay
the replies and refusals through the fleet-share client.
