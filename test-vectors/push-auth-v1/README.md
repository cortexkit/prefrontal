# Push Auth-mode samples

Samples for the phone of core's two sender-key operations and of v2 (HPKE
Auth) sealed push envelopes. They use the cross-language corpus test keys.

## Corpus

`push-sealed-payload.json` is the published Commons interop fixture. SHA-256
`b05e1b6018ad87a9e79650ecb048b773a9405659810a3dab1a52ac2ace548f9f`; the tests
fail if it changes. Its `mac_sender` key is the sender key held by
`kem:mac-push:1` in the samples below, and its `imposter` key is the second
sender key, `kem:mac-push:2`. `SHA256SUMS` pins every JSON, JCS and per-sample
SHA-256 file; verify it with `sha256sum -c SHA256SUMS` from this directory.

## Operation samples

Each sample has a readable `.json`, its canonical bytes in `.jcs` (sorted keys,
compact, no trailing newline) and SHA-256 of those bytes in `.sha256`. Each is
`{method, params, result}` or, for a refusal, `{method, params, error}`, where
`error` is the error frame body `{code, message, detail?}`. They are the real
operations' output, produced and checked by
`crates/prefrontal-core-module/src/runtime_tests/others/push_auth.rs`
(`sender_key_op_samples_are_the_ops_output`).

| Sample | What it shows |
| --- | --- |
| `sender-keys-current` | one configured key: `state: "current"` |
| `sender-keys-retiring` | `phone_push.sender_keys = ["kem:mac-push:2", "kem:mac-push:1"]`: the first is current, the other retiring |
| `sender-keys-vault-outage` | the vault cannot be read: `sender_keys_unavailable`, never an empty list; keep the stored keys |
| `sender-key-ack` | an acknowledgement of both keys; `sealWith` names the key core seals with for this phone |
| `sender-key-ack-unknown` | an acknowledgement naming a key core does not serve: `unknown_sender_key`, nothing changed; `detail.unknownKeyIds` lists the refused ids and `detail.servedKeyIds` the ids core serves |

Both operations are served only to a paired phone's attested route
(`fed-phone:<fingerprint>`); the acknowledgement is stored under that
fingerprint, never a request field. An acknowledgement replaces the phone's
whole set and is committed before the reply.

## v2 envelopes

`sealed-envelopes.json` seals eight real plaintext samples from
`push-plaintext-v1` (a pointer-only ask delivery, two ask deliveries carrying a
question, a thread update, three card deliveries and a retraction) from `mac_sender`
to `phone_recipient` through core's Auth sealing
path. Each envelope is `0x02 || key_id(8) || enc(32) || ciphertext`, HPKE info
`cortexkit-push-seal/v2/auth`, associated data `0x02 || key_id`, and opens with
`open_auth(phone_recipient.sk, mac_sender.pk, envelope)` to the sample's exact
`.jcs` bytes (`plaintext_sha256` pins them). Card envelopes carry the
per-computer scoped `notificationId`. These envelopes include the two
`sandbox_escape` deliveries (added under tag `push-auth-vectors-v1.4`), with `viaWorker: true` for a worker and no
`viaWorker` for the head. HPKE seals with a fresh ephemeral
key, so regenerating changes the envelope bytes but never what they open to.
The whitespace-only and over-budget fallback plaintext samples are documented
in `push-plaintext-v1` but are not among these Auth envelope examples.
The regeneration test refreshes `SHA256SUMS` with the changed samples and
checks the manifest when it validates the envelopes. The `room_mention` kind
is additive and seals through the same Auth path: the envelope shape and the
open check are kind-independent, so no new envelope case is pinned here. The
three new `room_mention` plaintext fixtures in `push-plaintext-v1`
(`room-mention`, `room-mention-floor`, `room-mention-unregistered`) open the
same way.

Regenerate every file here except the corpus with:

```sh
UPDATE_PUSH_AUTH_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(/(v2_envelope_samples_open_to_the_plaintext_samples|sender_key_op_samples_are_the_ops_output)$/)'
```
