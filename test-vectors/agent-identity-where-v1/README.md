# Agent whereabouts handler samples

The four JSON files are copied byte for byte from the published
`cortexkit-agent-identity` 0.2.0 crate's `test-vectors/agent-sessions-v1/`
directory. They were captured from the real
Entorhinal handler. Core replays them through head-registration and
residence-flip admission, not a parallel test-only decoder.

The shared crate's held-agent samples populate `holder_name`. The moving
samples exercise admission when an older producer reports an in-progress move.
