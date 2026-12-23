# Sidekick for sessions a module starts

Replies from the real handlers to a `sidekick` call from a session that another module owns (a Worker-kind scope whose owner isn't prefrontal), with a scripted runner.

- `completed.json`
- `mixed-root-refused.json`
- `background-refused.json`
- `root-refused.json`
- `keepalive-sequence.json`
- `sidekick-preset.json`
- `owner-catalog-request.json`
- `owner-catalog-reply.json`
- `SHA256SUMS`

`keepalive-sequence.json` records what the lane supervision loop hands its keepalive sender. Prefrontal doesn't yet declare `call-keepalive/v1` or send these on the wire.

To regenerate the samples and their checksums, run these from the repository root:

```sh
SIDEKICK_UPDATE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/module_sidekick_(vectors|queues|catalog)/)'
(cd test-vectors/sidekick-module-caller-v1 && shasum -a 256 *.json > SHA256SUMS)
```
