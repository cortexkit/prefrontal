# Project identity reader samples

`unknown-values.json` and `unknown-keys.json` are copied byte-for-byte from
the [CortexKit commons repository at 89132dc0](https://github.com/cortexkit/commons/commit/89132dc06f29461940d47d0c5a09ae11c9988f31),
`crates/cortexkit-project-identity/test-vectors/synthetic-forward-compatibility/`.
They are synthetic extensions of the real-handler samples, not handler captures.
Core replays them through its registry transport and policy adapters.

The real-handler samples from the same crate are already retained byte-for-byte
under `test-vectors/project-resolve-v1/` and hash-pinned by the consumer tests.
