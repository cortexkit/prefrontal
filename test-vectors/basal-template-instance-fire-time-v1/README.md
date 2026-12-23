# Template instance fire time

Copied byte for byte from the `basal` repository at commit `e5245b07`,
directory `test-vectors/template-instance-fire-time-v1/`. `SHA256SUMS` is the
producer's checksum file.

- `instantiate-reply.json` and `created-event-body.json` carry the same scheduled
  fire time in Unix milliseconds.
- `rescheduled-event-body.json` carries the next scheduled fire time after a
  repeating timer advances.
- All three come from remind-at v5, which marks its fire time as a due date with
  `fire_is_due: true`. A watch template's fire time is its next poll, so it sends
  `false` or leaves the field out, and core shows no date for it.
