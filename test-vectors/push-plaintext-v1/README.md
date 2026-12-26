# Push plaintext v1

Tags: `push-plaintext-vectors-v1`, `push-plaintext-vectors-v1.1` (every kind
carries `machineId`), and `push-plaintext-vectors-v1.2` (every fixture's
`eventAtMs` is distinct and increasing per ask or elicitation; created when
this set is published). These are the
exact JSON plaintext objects that core seals for push delivery.

`eventAtMs` strictly increases per ask or elicitation across every push kind.
When an event's own time does not exceed the last stamp core sealed for that
record, core seals the last stamp plus 1 ms. A settled question gets the
resolution alone. Older versions sent a retraction before it with the same
timestamp, so the resolution here is 1 ms later (`ask-retraction` 3000,
`ask-resolved` 3001). A resend of an event the phone
may already hold also carries a later stamp. The phone treats a stamp that
does not exceed the last one it saw for the record as a replay. `machineId` routes a tap to the sending computer and
is omitted when the daemon has not supplied an id. The phone uses `agentName` to
render the asking head's name. `agentId` is the stable registry identifier.
Neither attribution field is present when attribution cannot be resolved. The
identifier key remains exclusive: ask pushes use only `askId`, elicitation
pushes use only `elicitationId`, review replies use only `reviewId`, and room
mentions use only `roomId` plus `postSeq`.
Review replies use the `delivery` kind in the hosted push request, distinct from
the sealed plaintext's `review_reply` kind. The review id is the collapse id, so
a newer reply notification replaces an older one for the same review. Their
sealed plaintext names the agent and file and counts the notes with replies,
but never includes reply text. Non-form ask deliveries and ask thread updates
include the sanitized question when it is nonempty; whitespace-only questions
are omitted. When adding a question would take the final plaintext over the
2,048-byte limit, core omits
the question and still sends the push. Forms keep their bounded title summary,
and retractions and resolutions carry no question. Thread updates carry the
asking agent's attribution and a one-line `excerpt` of the agent's appended entry;
the person's own clarification never sends a thread-update push. The excerpt uses
the same 150-scalar notification-text rule as room mentions. If both lines exceed
the final 2,048-byte budget, core omits the question first, then the excerpt if
still necessary, and keeps the push.
Room mentions carry a one-line `excerpt` of the post instead of a question.
The excerpt is cleaned and cut exactly like an ask question, and the room
title follows the same rule. A meeting floor handover uses the same
`room_mention` kind with `reason: "floor"` and the `You have the floor`
excerpt; ordinary mentions omit `reason`. Each post keeps its own collapse id
(`roomId:postSeq`), so one mention never replaces another, and the hosted
push kind is `room_mention`. The `room_mention` kind is additive: existing
fixtures keep their exact bytes.

Person-addressed Cingulate cards (`el_` ids) use the existing `elicitation`
plaintext kind and hosted `delivery` kind. Their deliveries add `cardKind`
and `subject` (Cingulate's daemon-attested line, at most 200 Unicode scalar
values, sent unchanged).
The `push-plaintext-card-workers-v1` samples pin `sandbox_escape` deliveries
with and without `viaWorker`. The push includes `viaWorker: true` only when
Cingulate attests that a worker asked; otherwise the field is absent.
The phone derives the banner title from `cardKind`, for example “Approve secret
use” or “Approve on this phone”; core sends no requester-written text or title.
`elicitationId` and `machineId` route the tap to the card on its computer.
Approval-card `notificationId` values are per computer since [`elicitation-push-scope-v1`](../elicitation-push-scope-v1/).
`rich_ui` reaches only the phone named by the card's attested `device`; other
cards reach every paired phone. The device binding and expiry are not sealed
into the push. Retractions carry no `cardKind`, `subject`, or `viaWorker` and
have a higher `eventAtMs` than the delivery. Existing tool-access (`acc_`)
pushes have no new keys and keep their exact bytes.

A card that replaces an earlier one has `quiet: true` on a phone that rang for
the earlier one within the last hour. The app shows it without a sound. The
member is never `false`, and a card that opens again (`round`) never has it.

Form titles and ask questions share the same notification-text rule: Unicode
control characters and U+2028/U+2029 line separators become spaces, and text is
limited to 150 Unicode scalar values (a long value keeps 149 and ends in `…`).

Each fixture has a readable `.json`, exact RFC 8785 canonical bytes in `.jcs`
(UTF-8, no trailing newline), and SHA-256 of those `.jcs` bytes in `.sha256`
(64 lowercase hex characters, no trailing newline). `SHA256SUMS` pins every
fixture artifact (`.json`, `.jcs`, and `.sha256`), and can be checked with
`sha256sum -c SHA256SUMS` from this directory. The generator is `generate.py`;
run it with `python3 test-vectors/push-plaintext-v1/generate.py`.
To regenerate the thread-update sample from the sender's sealed plaintext, run
the `sealed_payload_keeps_ask_data_off_the_relay_plane` Rust test with
`CK_ASK_THREAD_UPDATE_VECTOR_OUTPUT` set to an absolute file path under
`target/scratch/`, then pass that file to the generator with
`--ask-thread-update PATH`.
Tests in `crates/prefrontal-ground/src/push_sender_tests.rs` compare the
producer output to these bytes and pin the digests. The phone app can pin each fixture
by tag, fixture name, and SHA-256.

Fixtures, covering each kind core seals:

| Fixture | Plaintext `kind` | Notes |
| --- | --- | --- |
| `ask-delivery` | `delivery` | pointer-only delivery with `agentName` and `agentId` |
| `ask-delivery-question` | `delivery` | non-form delivery with a question |
| `ask-delivery-question-cut` | `delivery` | 150-scalar question, with a multi-byte character at the cut |
| `ask-delivery-no-question` | `delivery` | question contains only whitespace and is omitted |
| `ask-delivery-question-over-budget` | `delivery` | a synthetic long `machineId` makes the plaintext exceed 2,048 bytes with its question; core omits the question and still sends the push |
| `ask-delivery-unresolved` | `delivery` | head not resolved: no attribution |
| `ask-thread-update` | `thread_update` | asking agent, question, and agent thread-entry excerpt |
| `ask-resolved` | `ask_resolved` | the hosted push kind is `resolved` |
| `ask-retraction` | `retraction` | |
| `elicitation-delivery` | `elicitation` | with `agentName` and `agentId` |
| `elicitation-retraction` | `retraction` | |
| `card-consent-delivery` | `elicitation` | person-addressed consent, with `cardKind`, `subject`, and attribution |
| `card-secret-use-delivery` | `elicitation` | person-addressed secret use; no secret name or value |
| `card-sandbox-escape-worker-delivery` | `elicitation` | sandbox escape asked by a worker; includes `viaWorker: true` |
| `card-sandbox-escape-head-delivery` | `elicitation` | sandbox escape asked by the head; no `viaWorker` |
| `card-retraction` | `retraction` | retracts `el_secret` after its delivery; no summary or attribution |
| `card-quiet-delivery` | `elicitation` | a card that replaces one this phone rang for within the hour: `quiet: true` |
| `review-reply-one-note` | `review_reply` | one replied note on `plan.md`, with `agentName` and `agentId`; hosted kind `delivery`, collapse id `rv_reply` |
| `review-reply-multi-note` | `review_reply` | three replied notes on the same review, with `agentName` and `agentId`; a later stamp replaces the one-note notification |
| `room-mention` | `room_mention` | ordinary mention with `agentName` and `agentId`; collapse id `rm_mention:4` |
| `room-mention-floor` | `room_mention` | floor handover with `reason: "floor"` and `You have the floor`; collapse id `rm_mention:5` |
| `room-mention-unregistered` | `room_mention` | unregistered author: `agentId` omitted, `agentName` present; collapse id `rm_mention:6` |

Every fixture carries `machineId`. The value `machine-from-hello` is a fixture
placeholder; a real push carries the daemon's 32-character lowercase hex
machine id, the same id Callosum sends the phone in its hello.
