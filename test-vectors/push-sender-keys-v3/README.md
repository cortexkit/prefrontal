# Sender keys with the ids of the phone's secrets

`push.sender_keys` and `push.sender_key_ack` on a computer whose vault holds a
secret for each paired phone. A phone reads its secrets with the vault's own
`push.secrets_read` (see [`push-secret-v1`](../push-secret-v1/README.md)) and says
here by their ids which ones it holds. On a computer with an older vault both
operations answer as in [`push-sender-keys-v2`](../push-sender-keys-v2/README.md).

Each file is `{method, params, result}` or, for a refusal, `{method, params,
error}`. The acknowledgements were sent in the order of this list by one phone.

- `sender-keys.json`: the newest key and the older one; `ack_members` now lists `secretIds` too.
- `ack-with-secret-id.json`: the phone holds both keys and a secret for the newest one. `secretIds` maps sender key ids to secret ids; a key without a secret is left out of it.
- `ack-secret-of-a-key-not-held.json`: refused, `secretIds` names a key that isn't in `keyIds`; everything noted before stays.
- `ack-secret-id-wrong-length.json`: refused, the id has 14 characters; everything noted before stays.
- `ack-secret-id-uppercase.json`: refused, the id is written in uppercase; everything noted before stays.
- `ack-secret-ids-not-an-object.json`: refused; everything noted before stays.
- `ack-without-secret-ids.json`: the phone names no secret, so the noted one is deleted.

The sealing key and the secret id are repeated bytes and belong to nobody. The
sender keys are the published test keys of `push-auth-v1`.

The files are the real handler's output, checked by
`secret_id_op_samples_are_the_ops_output`. Verify them with
`sha256sum -c SHA256SUMS`, and record them anew with:

```sh
UPDATE_PUSH_SENDER_KEYS_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(/secret_id_op_samples_are_the_ops_output$/)'
```
