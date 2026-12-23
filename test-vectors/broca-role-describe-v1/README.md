# Broca role.describe v1 test vectors

`role_describe.json` is the byte-for-byte `role.describe` reply from Broca v0.3.214 at `crates/broca-wire/tests/golden/role_describe.json`.

- SHA-256: `c70f69130228f30d9f18dc7c39b007dd4c8bbc52c92ee5090ff5aebe311cd7e6`
- The reply advertises `session_class` and includes `session_class.backup_classes: ["head"]`. This names Broca's backup placement; it is not an allowlist of classes Core may send.
- The reply also lists the `input_token_cap` and `structured_output` capability groups. Core uses neither yet and ignores both.

The versioned v0.3.206 role-description and `run.cancel` fixtures remain separate historical vectors. See [PROVENANCE.md](PROVENANCE.md) for producer details and their hashes.
