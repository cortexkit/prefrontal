# Pi persona material request for a router-selected Qwen model v1

`request.json` preserves the historical `persona.material` request the retired
Pi plugin sent at session start for OpenRouter's `qwen/qwen3-coder`. The deleted
Pi-side test (`R10c` in `packages/pi/test/persona-host-seam.test.ts`) originally
produced the exact capture. `persona.material` is now internal to Prefrontal;
this sample does not describe a supported management request.

The deleted Pi-side test supplied context facts in place of a call to
`persona.context_from_host_facts`, including `model.family: "qwen"`. The capture
fixes the working directory to `/fixture/worktree`,
the platform and `context.env.os` to `linux`, the date to `2026-01-01`, the
time zone to `UTC`, and the locale to `en-US`.

The Rust tests in `crates/prefrontal-core-module/tests/it/pi_persona_qwen_vector.rs`
check `request.json` against `SHA256SUMS` and replay it through the internal
resolver. For the replay only, they change `alfonso` to `swe-head` in the
target and context. Neither test rewrites the capture.

## Verify the frozen sample

```sh
cargo nextest run -p prefrontal-core-module --test it -E 'test(/pi_persona_qwen_vector/)'
```
