# Package persona vectors (v1)

Each JSON file records the method and params sent to basal's real op dispatch
as the core caller `reserved:prefrontal`, followed by the handler's `reply` or
`error`. The packages, persona digests, and agent IDs are synthetic. The
`$audience` digest sink resolves to the package instance's agent (`$self`).

| File | Exchange |
| --- | --- |
| `register-first-persona.json` | `alfonso` approves the version without a card. |
| `register-second-persona.json` | `alfonso-say` binds to the same approved version without a card. |
| `register-same-id-again.json` | Repeating `alfonso` with the same digest keeps its binding. |
| `register-same-id-new-digest.json` | Repeating `alfonso` with a new digest reports `persona_conflict`. |
| `ensure-alfonso.json` | A flow instance is ensured for an agent with `alfonso`. |
| `ensure-alfonso-say.json` | A flow instance is ensured for a different agent with `alfonso-say`. |
| `register-outside-bound.json` | A breakthrough digest exceeds the persona approval bound and files a card. |
| `ensure-source-mismatch.json` | Claiming the `magic-context` source returns `persona_source_mismatch`. |

`SHA256SUMS` covers all eight exchanges. To regenerate the files through the
handlers, run:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --test package_persona package_persona_vectors_match_real_dispatch_and_sha256sums -- --exact
```

Run the same command without `BASAL_WRITE_VECTORS=1` to check the bytes for drift.
