# worker.roles v1

Each JSON sample pairs a request with the corresponding handler result (inside
the transport's `result` envelope). Omit `agent_id` to read the computer's
choices, or pass a local Alfonso's ID to include that persona's delegates.

The result always lists `prefrontal/worker.swe@1`, `prefrontal/reader@1`,
and `prefrontal/panelist@1` in that order. `role` is `"builtin"`, a catalog
`{ "package", "version" }` pair, or null. `source` is `"builtin"`, `"computer"`,
`"persona"`, or null. Only `invalid` entries have a `reason`.

## Cases

- `computer-no-pin.json`: reading the computer's empty list of catalog role pins selects built-ins.
- `computer-pin.json`: one computer pin replaces a built-in role.
- `persona-delegate.json`: a persona delegate takes precedence over the computer.
- `before-first-read.json`: the computer's role pins have not been read; every choice is unknown.
- `persona-unread.json`: the computer's role pins are loaded, but the Alfonso's persona and its dependencies have not been read.
- `invalid-pin.json`: an invalid computer pin is identified, not replaced by a built-in.

`SHA256SUMS` covers the JSON samples in filename order.

## Regenerate and verify

Run the real-handler test with `UPDATE_WORKER_ROLES_VECTORS` set to the absolute
path of a writable output directory. Omit the variable to compare the handler's
replies and checksums with the checked-in samples.

```sh
cargo nextest run --locked -p prefrontal-core-module --lib \
  -E 'test(/worker_roles_vectors_match_real_handler/)'
```
