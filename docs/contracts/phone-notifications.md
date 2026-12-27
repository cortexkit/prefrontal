# Phone notifications: what the sealed text holds

**Producer/consumer contract:** Prefrontal writes and seals the text of every notification to a paired phone. The phone app opens it and decides what the person sees. Callosum and the hosted push service only carry the sealed bytes.

The recorded samples are the exact output of the real sender:

| Samples | What they cover |
| --- | --- |
| [`push-plaintext-v1`](../../test-vectors/push-plaintext-v1/README.md) | Questions, approval cards, review replies, room mentions |
| [`user-notice-push-v1`](../../test-vectors/user-notice-push-v1/README.md) | Notices and their hourly summary |
| [`agent-message-push-v1`](../../test-vectors/agent-message-push-v1/README.md) | Messages an agent sends to the person |
| [`push-confirmation-waiting-v1`](../../test-vectors/push-confirmation-waiting-v1/README.md) | A "Verify it's you" confirmation that waits on the phone |
| [`elicitation-push-scope-v1`](../../test-vectors/elicitation-push-scope-v1/README.md) | The id that keeps the notifications of two computers apart |
| [`push-auth-v1`](../../test-vectors/push-auth-v1/README.md) | The sealed envelope, and the two calls about sender keys |
| [`push-sender-keys-v3`](../../test-vectors/push-sender-keys-v3/README.md) | The two calls about sender keys, with the ids of the phone's secrets |
| [`push-secret-v1`](../../test-vectors/push-secret-v1/README.md) | How a phone reads its secrets from the vault, and envelopes sealed with one |

## Rules for every kind

- The text is one JSON object of at most 2,048 bytes.
- `kind` and `eventAtMs` (integer milliseconds) are always present.
- `machineId` names the computer that sent it, so that a tap goes to that computer. It is missing when the computer has no id yet, and `confirmation_waiting` and its `retraction` carry `computer` instead.
- `agentName` and `agentId` name the agent the notification is about. Both are missing when Prefrontal can't tell. `agentId` alone can be missing too.
- A field that this page calls optional is left out, never `null`.
- **An unknown field is ignored.** New fields can appear in any kind at any time.
- **An unknown `kind` is still a notification.** Show a plain text such as "Something new in Alfonso", and open the app's start page on a tap. Never drop it without a trace, and never guess its content. The exception is a kind that the push service sent as silent: ignore it.
- Text is meant for one line. Control characters and line separators are already spaces, except in a notice's `body`.

### Order and repeats

`eventAtMs` is a stamp, not only a time. For one record on one computer it always grows, also when the same notification is sent again. Keep the last stamp of each record and drop a text whose stamp isn't larger. Keep the stamp of a `retraction` and an `ask_resolved` as well: a delivery that arrives after them is older and must not show.

### Which notification a text belongs to

A later text with the same id replaces the earlier one, and a `retraction` or an `ask_resolved` takes that one away. This is also the collapse id the push service uses. A text that carries `notificationId` always uses that.

For a card, a notice and the summary, `notificationId` is the id without it, a full stop, and the first 16 lowercase hex digits of SHA-256 over `machineId`. Two computers number their notices alike, so without it the notice of one would replace the notice of the other. An app refuses a text whose `notificationId` doesn't match. It is missing when the computer has no `machineId` yet.

| Kind | Id |
| --- | --- |
| `delivery`, `thread_update`, `ask_resolved` | `askId` |
| `elicitation` | `notificationId`, or `elicitationId` without it |
| `review_reply` | `reviewId` |
| `room_mention` | `<roomId>:<postSeq>` |
| `notice` | `notificationId`, or `notice-<noticeId>` without it |
| `notice_summary` | `notificationId`, or `notice-summary` without it |
| `agent_message` | With `key`: `m:k:` and the first 32 hex digits of SHA-256 over the byte length of `agentId` (8 bytes, big endian), `agentId` and `key`. Without: `m:` and the first 32 hex digits of SHA-256 over `runner`, a line feed and `callKey`. |
| `confirmation_waiting` | `notificationId` |
| `retraction` | `notificationId`, `agentMessageId`, `askId` or `elicitationId`, whichever it carries, in this order |

## The kinds

### `delivery`

An agent asks the person a question, or a form opened its next round.

- Always: `askId`.
- Optional: `question` (at most 150 characters; missing for a form, for an empty question, and when the text would grow over the limit), `agentName`, `agentId`.
- For a form: `answerKind` (`"form"`), `title`, `questionCount`. Optional with them: `round` (from the second round on), `deadlineAtMs` (when silence decides).

### `thread_update`

The agent answered in a question's thread.

- Always: `askId`.
- Optional: `excerpt` (one line of the answer), `question`, `agentName`, `agentId`, and the form fields of `delivery`. `question` goes first when the text is too long.

### `ask_resolved`

Silent. The question is settled, or it left this computer with its Fonso: take its notification away. This is the only text about it; no `retraction` comes as well.

- Always: `askId`.

### `elicitation`

An approval card waits for the person.

- Always: `elicitationId`.
- Optional: `notificationId`, `cardKind` and `subject` (what is asked, attested by Cingulate), `viaWorker` (`true` when a worker asked; otherwise missing), `quiet` (`true` or missing), `round` (the card opened again), `agentName`, `agentId`.

The app chooses the title from `cardKind`. For a `cardKind` it doesn't know it uses a general title such as "Approval needed".

`quiet: true` comes when the card takes the place of one that already rang on this phone within the last hour. Show its notification without a sound or a vibration. The earlier notification has been taken away, so don't skip this one.

### `review_reply`

An agent replied to notes in the person's review. The reply isn't in the text.

- Always: `reviewId`, `fileName`, `repliedNotes`.
- Optional: `agentName`, `agentId`.

### `room_mention`

A post in a room names the person.

- Always: `roomId`, `roomTitle`, `postSeq`, `excerpt`, `agentName`.
- Optional: `agentId`, `reason` (`"floor"` when a meeting gives the person the floor).

### `notice`

A notice an agent, an automation or CortexKit itself sent.

- Always: `noticeId`, `title`, `severity` (`"attention"` or `"urgent"`), `sender` with `kind` (`"agent"`, `"flow"`, `"module"` or `"system"`), `id` and `name`.
- Some system notices include `words`: a `title` text and, if there is a body, a `body` text using the phrases from `--causes`. Use the English `title` and `body` as fallbacks. A phrase without `module` belongs to Prefrontal (`prefrontal`) when `senderKind` is `system`, and to the module in `senderId` when it is `module`. In a notice of an `agent` or a `flow`, every phrase names its module; never take it from a name. If the push JSON is more than 2048 bytes before sealing, the sender drops `words` before trimming the English.
- Optional: `notificationId`; `body`; for an automation, `sender.subject`, the agent it belongs to, which can be `null`.

A long `body` is cut first, then `title`, then the sender's name.

### `notice_summary`

Several notices of the last hour in one.

- Always: `count`, `noticeIds`, `senderNames`.
- Optional: `notificationId`.

`count` is exact. The two lists can be shorter than it, and even empty, because they are cut to fit. The newest notice comes first.

### `agent_message`

An agent wrote to the person.

- Always: `agentId`, `sender` (as in `notice`), `callKey`, `sessionId`, `runner`, `harness` (together they name the message in the chat), `excerpt` (at most 200 characters), `level` (`"attention"` or `"urgent"`).
- Optional: `key`, when the message stands for a condition that later messages update.

### `confirmation_waiting`

A computer waits for "Verify it's you" on this phone.

- Always: `computer` (the computer's pairing key, 64 hex digits), `computer_name`, `request_ref`, `expires_at_ms`, `notificationId`.

Don't show it after `expires_at_ms`. It carries no approval action.

### `retraction`

Silent. Take the notification away.

- Always one of: `elicitationId`, with `notificationId` and `round` when the card's own notification had them; `agentMessageId` with `agentId`; `request_ref` with `computer` and `notificationId`.
- A computer with an older version also sends one with `askId` when a question is settled, together with `ask_resolved`.

## The sender's key

Every text is sealed to the phone and signed with a key that belongs to the computer. The envelope is `0x02 || key id (8 bytes) || encapsulated key (32) || ciphertext`; [`push-auth-v1`](../../test-vectors/push-auth-v1/README.md) has the exact parameters and envelopes to open. The key id is the first 8 bytes of SHA-256 over the public key.

1. **Learn.** The paired phone calls `push.sender_keys` on the computer over its own connection. The answer lists every key with `keyId`, `publicKey` and `state` (`current` or `retiring`). An app keeps the keys for each computer apart.
2. **Say what you hold.** After it saved the keys, the phone calls `push.sender_key_ack` with all `keyIds` it holds for this computer. The computer seals only with a key from that list and answers which one (`sealWith`). Without this call it sends nothing to the phone.
3. **Accept.** Open a text only with a key that is in the app's list for one of its computers. Refuse every other text, and the old envelope without a sender (first byte `0x01`).

**The phone's own key.** In the same acknowledgement the phone names the public key that texts are sealed to, as `sealKey`: 64 lowercase hex digits. Without it the computer takes that key from the push service, and whoever controlled the service could name another one and read the texts. Once a phone has named its key, the computer seals to that key only.

- Send `sealKey` only when the answer of `push.sender_keys` lists it in `ack_members`. An older computer refuses a member it doesn't know.
- Send it with every acknowledgement. One without it deletes the noted key, and the push service's key counts again.
- After the phone made a new key pair, acknowledge again at once. Until then texts are still sealed to the old key.

A computer forgets a phone's key ids and its `sealKey` when the phone has been missing from the account's list of devices for 30 days. The next acknowledgement brings both back. [`push-sender-keys-v2`](../../test-vectors/push-sender-keys-v2/README.md) has the calls, answers and refusals.

**The phone's secret.** Somebody can record a sealed text today and open it once today's key exchange can be broken, for example with a quantum computer. A secret that only this phone and this computer share prevents that. The phone reads its secrets, one for each of the computer's keys, from the computer's vault over its own connection with `push.secrets_read` ([`push-secret-v1`](../../test-vectors/push-secret-v1/README.md)). Prefrontal never gets a secret, only its id.

- In the acknowledgement, `secretIds` maps a sender key id to the id of the secret that belongs to it. Both are 16 lowercase hex digits. Leave out a key without a secret.
- Send `secretIds` only when the answer of `push.sender_keys` lists it in `ack_members`.
- Send it with every acknowledgement. One without it deletes the noted ids.
- A key that isn't in `keyIds`, or an id in another form, refuses the whole acknowledgement with `invalid_params`, and nothing changes.
- With the secret the envelope is `0x03 || key id (8 bytes) || encapsulated key (32) || ciphertext`, with the same limits. A text can still come with `0x02`, for example after the computer's vault was restored from an older backup. So an app opens both.

`sealWith` names the newest key whose secret the phone holds, or else the newest key the phone holds. [`push-sender-keys-v3`](../../test-vectors/push-sender-keys-v3/README.md) has both calls with these members.

**A new key** comes the same way. The computer lists the new key as `current` and the old one as `retiring`, and goes on sealing with the old one for a phone that has only said it holds that one. A computer makes a new key after a year. The old one stays for at least 30 days, and after that until every paired phone has said that it holds the new one, or until the next key is due. It can be used as long as it is listed. So an app does both calls each time it connects to the computer, removes a stored key that is no longer listed, and needs nothing else.

`sender_keys_unavailable` means that the computer can't read its keys at the moment: keep the stored ones. `unknown_sender_key` means that a key in the call is no longer served: read the list again.
