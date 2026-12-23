# Confirmation waiting pushes

`samples.json` records the management handler's requests, outcomes and captured
`callosum.push_submit` envelopes. The lab recipient opens each envelope and
verifies its sender using the key it acknowledged. The plaintext alongside
each envelope is what the phone can read, not cloud alert text. Ciphertext is
randomized.

## Connected Devices to Agent Coordination

Only Connected Devices' own daemon-stamped `reserved:callosum` management route
may call the two declared changes. A route for a paired device is not the
module's own route.

- `push.confirmation_waiting {device, computer, computer_name, request_ref, expires_at_ms, event_ms}`.
  `device` is the attested phone fingerprint. `computer` is the computer's
  32-byte pairing static key as Connected Devices already carries it: exactly
  64 lowercase hex characters, not the sender vault key or the daemon machine
  ID. Any other form is refused `invalid_params`. `request_ref` is sealed
  without normalization. `expires_at_ms` and `event_ms` are integer
  milliseconds. A new alert needs an expiry in `(now, now + 300000]`.
- `push.confirmation_ended {device, request_ref, event_ms}`. This records the
  end even if no alert has been sent yet. After a successful or indeterminate
  submit it attempts one silent retraction. The retraction has no expiry and
  uses the same collapse ID as the alert, also included as `notificationId` in
  both sealed payloads. Both sealed payloads carry the event stamp as
  `eventAtMs`, the field the phone already reads. Ending a request prevents a
  pending submit; a submit
  already handed to the push service can only be retracted best effort.

Results are `{ "status": ..., "already_sent": ... }`. `already_sent` means
the same operation for this phone and reference was already recorded, not that
APNs delivered it. Repeats report the recorded state and do not start a submit.

| Status | Meaning |
| --- | --- |
| `sent` | The alert submit was accepted. |
| `retry_scheduled` | A definite temporary alert failure will be retried if the request is still open and unexpired. |
| `withdrawn` | The retraction submit was accepted, or a repeated waiting call found a recorded end. |
| `not_sent` | Nothing was submitted successfully; this includes ending an alert before it could be sent. |
| `wire_unavailable` | Production transport is gated pending deployment of the new kind. |
| `submit_indeterminate` | A submit might have been accepted; it will not be retried. The end may still retract an indeterminate alert. |

`device_unknown`, `no_acknowledged_key`, `invalid_params`, and
`caller_not_permitted` are management errors. A repeated recorded error carries
`detail.already_sent: true`.

## Agent Coordination to Connected Devices and CLOUD

Production transport stays off until Connected Devices and CLOUD accept the
expiry-bearing kind and phone readers handle it. `callosum.push_submit` needs
`kind: "confirmation_waiting"` and a required `expires_at_ms` **decimal
string** for that kind; preserve both when forwarding according to Connected
Devices' `docs/push-wire.md`. CLOUD
must reject a past expiry or one more than five minutes away, use
`floor(expires_at_ms / 1000)` as `apns-expiration`, and use its fixed plain
alert with no approval actions. The existing silent `retraction` kind does not
carry `expires_at_ms`. Neither the cloud request nor the sealed payload carries
the daemon request ID or its approval content.

`submit-wire.json` records the compact local request bytes for the alert and
its post-expiry retraction from Connected Devices' preview of the
`push-submit-vectors-v3.3` contract described in `docs/push-wire.md`. The test
also checks that the local alert fields project to CLOUD's accepted body after
Connected Devices renames `target_x25519_pubkey_hex` to `x25519_pubkey_hex`
and removes the local operation wrapper. These transport samples check the
frame boundary; only `samples.json` contains ciphertext for the lab phone.

## Regeneration

From the worktree root:

```sh
UPDATE_CONFIRMATION_PUSH_SAMPLES="$PWD/confirmation-push-generated.json" \
  cargo nextest run --locked -p prefrontal-core-module --lib \
  -E 'test(/confirmation_push_real_handler_samples$/)'
```

When running on a remote build host, copy `confirmation-push-generated.json`
back to the worktree.
Move the generated file to `test-vectors/push-confirmation-waiting-v1/samples.json`,
then run from the worktree root:

```sh
(cd test-vectors/push-confirmation-waiting-v1 && shasum -a 256 README.md samples.json submit-wire.json > SHA256SUMS)
```
