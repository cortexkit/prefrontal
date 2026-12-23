# Package persona vectors (v1.1)

Adds to `package-persona-v1`. Each JSON file records the method and params sent
to basal's real op dispatch as the core caller `reserved:prefrontal`, followed
by the handler's `reply`. The packages and persona digests are synthetic.

A version that is approved but not by a persona still runs, yet its `persona`
member keeps `approved: false`. Its `reason` then names how the version was
approved, read from the stored approval kind:

| Approval kind | `reason` |
| --- | --- |
| `card` | `approved_by_card` |
| `import` | `approved_by_import` |
| `policy` (a rule other than `persona`) | `approved_by_policy` |
| `unknown` or none recorded | `approved_by_unknown` |

A reason already recorded on the persona's binding (for example
`bound_template` from before the card was approved) takes precedence.

| File | Exchange |
| --- | --- |
| `register-card-approved.json` | `alfonso` binds to a version already approved by its own card: `approved: false`, `reason: "approved_by_card"`. |
| `register-persona-approved.json` | For contrast, `alfonso` approves a version without a card: `approved: true`, `reason: null`. |

`SHA256SUMS` covers both exchanges. To regenerate the files through the
handlers, run:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --test package_persona package_persona_approved_by_vectors_match_real_dispatch_and_sha256sums -- --exact
```

Run the same command without `BASAL_WRITE_VECTORS=1` to check the bytes for drift.
