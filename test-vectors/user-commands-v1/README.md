# Person-only user command contract vectors

Copied byte for byte from the crates.io archives for the CortexKit commons
repository (`https://github.com/cortexkit/commons`):

- `cortexkit-role-llm-runner` 0.10.78 (revision `38cbbfc1`), `test-vectors/llm-runner-v1/user-commands.json`.
  Invocation bodies omit `session_ref`; the route supplies session identity.
- `cortexkit-role-tool-provider` 0.15.43 (revision `2d27937e`), `test-vectors/tool-provider-v1/user-commands.json`.

Each subdirectory retains its release's complete, unmodified `SHA256SUMS` index;
only `user-commands.json` is vendored from those indexes. Rust tests verify its
checksum and equality to the pinned crate's embedded vectors. The corresponding
conformance kits are pinned to 0.19.82 and 0.15.48 in Cargo manifests.

Core exposes `session.user_command` and `session.user_command_status` on its
management surface. A target may be a
`session` from core's session list or a `session_ref` (core scope reference or
runner reference); the fields are mutually exclusive. Invocation fields are
`command`, verbatim `input` (up to 4096 bytes), and `invocation_id` (1–4096
bytes). Status takes `call_key`. A verified transport caller namespaces the app's
invocation ID through a SHA-256 digest of the caller/app-ID tuple; callers cannot
supply that identity in request fields. Core attests itself as the runner's
owner, and returns the runner's call key and reply unchanged. Status is a direct
read. Following the published llm-runner contract's user-commands section, apps
poll every 2–10 seconds while an invocation is accepted.

Workers are refused as `no_person` before runner discovery. Targets without a
registered runner and runners omitting the group are refused as
`user_commands_unsupported`, with detail reason `no_runner_for_session` or
`runner_group_missing`. Provider/runner refusals retain their original detail.
There is no command notice path, reply store, transcript write or history write
in core.
