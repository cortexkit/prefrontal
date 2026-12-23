# User notice push samples

`user-notice-push-samples.json` contains five captured records, in this order.
Each case is tagged once and shared by the phone notification extension, hosted
push worker and Callosum submit validator; records are not duplicated per reader.

| Tag (case) | Kind | Input | Interruption level |
| --- | --- | --- | --- |
| `notice_budget_2000_character_body` | `notice` | Urgent agent notice with a 120-scalar escaped/multibyte title and a 2,000-character body | `active` |
| `notice_summary_budget_180_notices` | `notice_summary` | Attention summary of 180 notices from 180 senders | `active` |
| `urgent_agent_notice` | `notice` | Failed release validation, with a one-line title and short body | `active` |
| `attention_summary_three_notices_two_senders` | `notice_summary` | Three release-review notices from two agents | `active` |
| `urgent_system_notice` | `notice` | Failed nightly backup, with a one-line title and short body | `time-sensitive` |

Each record pairs the plaintext opened from the real sender's authenticated-sender
sealed payload with `PushSubmission::request()`'s exact `callosum.push_submit` body.
The vault, phone roster and transport are test doubles; serialization, event
stamping, payload budgeting, sealing, submission planning and receipt handling
are the production paths. The test keys and target are not live credentials.
Ciphertext is randomized, so regeneration changes the sealed bytes.

The two budget cases retain their oversized inputs. The single's body is trimmed
first, then its title and sender name if needed. The summary's count remains exact
even when trailing `senderNames` or `noticeIds` have to be omitted to fit the final
2,048-byte plaintext budget. Summary arrays are ordered most recently updated
first (descending notice id breaks ties); sender names are deduplicated.
A single notice's record is `notice-<numeric id>`, the summary's `notice-summary`.
The collapse id adds a full stop and the first 16 lowercase hex digits of SHA-256
over `machineId`, because two computers number their notices alike. The sealed text
carries the same string as `notificationId`. A computer without a machine id sends
the record as the collapse id and no `notificationId`. Delivery keys are stored
locally, not sent to Callosum.

## Fields

Each record has `tag` (the case name above), `kind` (`notice` or
`notice_summary`), `plaintext` (the JSON opened from the seal) and `submit` (the
request sent to the relay).

Both plaintext kinds contain:

| Field | Meaning |
| --- | --- |
| `kind` | `notice` or `notice_summary` |
| `eventAtMs` | Durable, monotonically stamped event time in Unix milliseconds |
| `machineId` | The daemon's machine identity, supplied through the push-target lookup; production omits it if unavailable, but every sample supplies `machine-from-hello`, like the ask/card sample tests |
| `notificationId` | The collapse id; missing together with `machineId` |

`notice` adds:

| Field | Meaning |
| --- | --- |
| `noticeId` | Numeric notice row id |
| `title` | Single-line notice title, subject to the seal budget |
| `body` | Optional notice body, subject to the seal budget |
| `sender.kind` | Row's sender kind: `agent` or `system` |
| `sender.id` | Row's sender id; for an agent this is core's agent id, the same identity other push kinds send as `agentId` |
| `sender.name` | Agent display name when available, otherwise the sender id; `Alfonso` for a system notice; subject to the seal budget |
| `severity` | Delivered notice severity: `urgent` or `attention`. Info notices never push. A summary carries no severity, since it gathers attention notices only |

`notice_summary` adds:

| Field | Meaning |
| --- | --- |
| `count` | Exact number of notices represented, including any whose ids or sender names were trimmed |
| `noticeIds` | Numeric notice row ids, possibly truncated to fit the budget |
| `senderNames` | Deduplicated sender display names (or ids when no display name is available), possibly truncated to fit the budget |

`submit.method` is `callosum.push_submit`. Its `params` fields are `kind`,
`collapse_id`, `environment` (`sandbox` here), `interruption_level`,
`sealed_payload_base64` (the randomized authenticated-sender sealed plaintext) and
`target_x25519_pubkey_hex` (the test phone's public key). Relay parameter names
use the casing shown above; notice data stays inside the seal.

Callosum acceptance is pending its readers-first addition of both kinds. Core
must not substitute another kind's fixed alert text when either is refused.
Urgent system singles request `time-sensitive`; urgent agent singles, attention
singles and summaries request `active`.

Regenerate from the worktree root with:

```sh
UPDATE_NOTICE_PUSH_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/notice_sealed_budget_and_tagged_real_sender_samples$/)'
```

Then refresh the two checksums from the repository root:

```sh
(cd test-vectors/user-notice-push-v1 && shasum -a 256 user-notice-push-samples.json README.md > SHA256SUMS)
```

`SHA256SUMS` covers the JSON and this README; verify it with
`shasum -a 256 -c SHA256SUMS` from this directory. The ordinary test opens the
captured seals, checks the budget and compares every saved plaintext and stable
submit field with the current sender. It does not compare randomized ciphertext.
