# flow-card-explanations-v1

These samples capture the full current requests, including optional structured members when present. `flow-card-structure-v1` has additional structured-content cases.

The producer-side `consent.request` bodies for package approval cards come from core's `ensure_package_card` handler, using fixture manifests and a test transport. The vectors pin the requests, not the cards served to apps.

| File | What it holds |
| --- | --- |
| `package-v2.json` | Version 2 of a package whose version 1 was approved. It carries `explanation`, the author's `changes` note, and `comparison` rows replacing quiet delivery with waking delivery. |
| `package-v1.json` | Version 1, with `explanation` and `capabilities` rows. There is no approved earlier version, so there is no `changes` or `comparison`. |
| `legacy-package.json` | A manifest without an author's explanation or changes note. Its `explanation` falls back to the manifest's purpose, and it has `capabilities` rows. |

## The two fields

- `explanation` is `{label: "What it does", text}`, and `changes` is `{label: "What changed", text}`.
- The text is plain text with newlines. The author's text from the manifest is copied exactly; a missing or empty explanation falls back to the purpose. `changes` carries only the author's note, with core's comparison in structured rows instead of appended prose.
- Core sends these two fields only on `package` and `flow_install` requests when the receiving module advertises `consent-card-explanations/v1`.
- The samples omit the old `Purpose` and `Runs` facts and prose `preview`. New cards use the title `New flow` and an install question; updates use `Flow update` and a versioned update question. None of these manifests has a missing event, so none has `warnings`.

## Regenerating

From the repository root, then review the changed bytes:

```sh
PREFRONTAL_WRITE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(=package_card::tests::flow_card_explanations_match_pinned_real_handler_samples)'
```

Remote build servers cannot overwrite tracked files. Set `PREFRONTAL_VECTOR_OUTPUT_DIR="$PWD/vector-output"` alongside `PREFRONTAL_WRITE_VECTORS=1` to record into an untracked directory instead. The Agent Foundational Toolkit (AFT) launches remote commands through its `bash` tool; its `return_paths` array selects files to copy back to the local worktree. List each of `vector-output/flow-card-explanations-v1/{package-v2,package-v1,legacy-package}.json` as a separate entry in that array, or copy those output files back manually with another runner. Review and copy the returned bytes into this directory, then rerun the test without the write flag to verify the pinned samples. Recording mode writes samples; it does not verify the committed ones.

`SHA256SUMS` records SHA-256 of the exact JSON bytes. After regeneration, update it from this directory with `shasum -a 256 legacy-package.json package-v1.json package-v2.json > SHA256SUMS`.
