# Occipital artifact reads v1

Captured from Prefrontal's real management handlers through the in-process
`ModuleHarness`. The harness supplies the bind principal the daemon attests in
production, `reserved:occipital`. The artifact IDs, project, and bytes are synthetic.
The sealed file is a 24-byte MP4 `ftyp` box, not a playable video.

The grant is for sealed files addressed by `artifactId`, across projects.
Occipital checks that a `say` record in a chat the requesting app can read names
the artifact before calling Prefrontal. The grant does not cover ask attachments
or other artifact operations.

| Sample | Expected reply |
| --- | --- |
| `stat-sealed.json` | Sealed video metadata with the SHA-256 of the entire file |
| `read-range.json` / `read-range.bin` | Eight raw bytes (`ftypisom`) starting at offset four, with `FLAG_BINARY` |
| `not-sealed.json` | `artifact_not_sealed` |
| `not-byte-backed.json` | `artifact_not_byte_backed` for a link |
| `unknown.json` | `artifact_unknown` |
| `range-too-large.json` | `range_too_large` with `detail.maxLength = 1048576` |

Each JSON sample records the request, reply frame type and flags, and either
the JSON reply or the raw body filename, size, and SHA-256. `SHA256SUMS` covers
all captures, including the binary body.

## Verify and regenerate

Run the Rust test on the Linux runner from the repository root:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(=artifact_range_tests::occipital_tests::occipital_read_vectors)'
(cd test-vectors/artifact-occipital-read-v1 && sha256sum -c SHA256SUMS)
```

To recapture, prefix the nextest command with `UPDATE_ARTIFACT_RANGE_VECTORS=1`
and refresh the checksums after retrieving the captures:

```sh
(cd test-vectors/artifact-occipital-read-v1 && sha256sum *.json *.bin | sort -k2 > SHA256SUMS)
```
