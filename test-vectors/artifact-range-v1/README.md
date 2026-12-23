# Artifact range v1

Captured from core's real `CoreHandler` through subc-client-rs 0.30.12's in-process `ModuleHarness` and terminal reply-frame writer. No daemon, model, or phone is needed. The harness supplies the route-binding principal that a daemon would attest in production: the Callosum operator with harness `fed-phone:range-fixture`. The phone is not registered as an agent. IDs and content are synthetic.

Each JSON file records the management request and the observed reply frame type, numeric flags, and `binary` (`FLAG_BINARY`, bit 0). JSON replies retain the normal management envelope: stat metadata is under `result`, and refusals carry `code`, `message`, and optional `detail`. A binary response has **only raw bytes** in its body, not JSON or base64. Its JSON companion names the separate `.bin` body, raw length, and SHA-256.

## Cases

| Sample | Expected reply |
| --- | --- |
| `stat-sealed.json` | Sealed file metadata with its additive `artifactId` and SHA-256 of the complete file (not the BLAKE3 address used to locate it in content-addressed storage) |
| `stat-unsealed.json` | Growing file metadata with its additive `artifactId`; `sha256` is absent, not null or empty |
| `full-range.json` / `.bin` | Full 1,048,576-byte binary range, addressed by `artifactId` |
| `last-range.json` / `.bin` | Short final 37-byte binary range, addressed by `requestID` and `index` |
| `end-range.json` / `.bin` | Zero-byte binary body at EOF |
| `range-too-large.json` | Ordinary JSON error frame: `range_too_large`, `detail.maxLength = 1048576` |

The sealed file is 1,048,613 bytes: byte at offset `i` is `i % 256`, including non-UTF-8 and zero bytes. The growing file is the 13 bytes `growing\0\xfffile`. `SHA256SUMS` covers all six JSON captures and all three binary bodies, including the empty body.

The growing file's generated id is normalized to `<unsealed-artifact>` in its stat capture; the test checks the actual returned id before normalization.

## Verify and regenerate

Run Rust commands on the Linux runner from the repository root:

```sh
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 cargo nextest run -p prefrontal-core-module --bins -E 'test(/^artifact_range_tests::/)' --no-fail-fast
(cd test-vectors/artifact-range-v1 && sha256sum -c SHA256SUMS)
```

To recapture, prefix the nextest command with `UPDATE_ARTIFACT_RANGE_VECTORS=1`. It writes each sample from the actual reply frame; normal tests only read and compare. Refresh the checksums after recapture:

```sh
(cd test-vectors/artifact-range-v1 && sha256sum *.json *.bin | sort -k2 > SHA256SUMS)
```

The tests separately assert known payload bytes, expected JSON fields, and the binary flag before comparing captures. They also exercise unsealed bytes, invalid requests, offsets beyond EOF, legacy inline attachments, agent project authority, operator ask audiences, association mismatches, and caller-supplied operator-stamp rejection.
