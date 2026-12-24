# Sender keys with the phone's own sealing key

`push.sender_keys` and `push.sender_key_ack` since a phone can name its own
sealing key (`sealKey`). For these two operations the files replace the
operation samples in [`push-auth-v1`](../push-auth-v1/README.md), which stay as
they were published.

Each file is `{method, params, result}` or, for a refusal, `{method, params,
error}`. The acknowledgements were sent in the order of this list by one phone.

- `sender-keys.json`: the keys this computer serves; `ack_members` lists what an acknowledgement may hold beside `keyIds`.
- `ack-with-seal-key.json`: the phone names its sealing key; from now on it is the only key this computer seals to for that phone.
- `ack-another-seal-key.json`: the phone names a newer key, which replaces the first.
- `ack-seal-key-wrong-length.json`: refused, the key has 62 characters; the newer key stays noted.
- `ack-seal-key-uppercase.json`: refused, the key is written in uppercase; the newer key stays noted.
- `ack-seal-key-all-zeros.json`: refused, the key is all zeros; the newer key stays noted.
- `ack-without-seal-key.json`: the phone names no key, so the noted one is deleted and the push service's key counts again.

The sealing keys are repeated bytes (`a1…`, `b2…`) and belong to nobody. The
sender key is the published test key `mac_sender` of `push-auth-v1`.

The files are the real handler's output, checked by
`seal_key_op_samples_are_the_ops_output`. Verify them with
`sha256sum -c SHA256SUMS`, and record them anew with:

```sh
UPDATE_PUSH_SENDER_KEYS_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(/seal_key_op_samples_are_the_ops_output$/)'
```
