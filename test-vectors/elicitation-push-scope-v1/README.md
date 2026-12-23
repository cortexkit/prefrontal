# elicitation-push-scope-v1

Approval-card pushes with a per-computer notification ID. Two computers can
each hold a card with the same ID
(`el_1`). If both banners used the bare card id, a retraction from one
computer could remove the other computer's banner.

## The id

`notificationId` = `{elicitationId}.{m}`, where `m` is the first 16 lowercase
hex characters of SHA-256 over the UTF-8 bytes of the sealed `machineId`.

- The push is sent with that string as its APNs collapse id, and the sealed
  plaintext carries it as `notificationId`, beside `elicitationId` and
  `machineId`.
- A retraction of the card carries the same `notificationId` and is sent under
  the same collapse id.
- The id depends only on the computer, not on the key that seals the push, so a
  sender-key change between delivery and retraction doesn't break the match.
- Only approval-card pushes (`kind: "elicitation"` and their retractions) use
  it. Ask, review, room-mention and agent-message pushes are unchanged.
- When the card id is longer than 46 bytes, or the computer has no machine id,
  the push uses today's form: no `notificationId`, and the bare card id as the
  collapse id.

## What a reader checks

When `notificationId` is present, the notification identifier must equal it,
and it must equal `elicitationId + "." + hex16(sha256(utf8(machineId)))`. A push
that fails either check is refused. When it is absent, the identifier must
equal `elicitationId`, as before.

## Files

Each file holds the decrypted `plaintext` and the `collapse_id` it was sent
under. All except the refusal sample come from prefrontal's real push path,
with fixed machine ids and stamps.

| File | Case |
| --- | --- |
| `scoped-delivery.json`, `scoped-retraction.json` | A card and its retraction, with the per-computer id. |
| `shared-a-delivery.json`, `shared-a-retraction.json` | Card `el_1` on computer A. |
| `shared-b-delivery.json`, `shared-b-retraction.json` | The same card id on computer B, with a different id. |
| `unscoped-delivery.json`, `unscoped-retraction.json` | Today's form, for comparison. |
| `long-card-delivery.json` | A 47-byte card id, sent in today's form. |
| `refusal-notification-id-mismatch.json` | Built by hand from `scoped-delivery.json` with the last hex digit changed. Its `refusal` names the expected outcome: the reader refuses it. |

Prefrontal sends the new form only after the phone build that reads it is
installed. Until then every push is in today's form.

`SHA256SUMS` pins every file. These are published samples: publish a new set
beside this one instead of changing them in place.
