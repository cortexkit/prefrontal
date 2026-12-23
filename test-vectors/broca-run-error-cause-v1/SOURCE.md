# Pinned sample provenance

The original `SHA256SUMS` is also unchanged. Its SHA-256 is
`08ea330b1ae2c85265cb3f0b8f9c7073495e7b03ea2c603418d830c3af84c785`.
Verify the original payloads and README from this directory with:

```sh
shasum -a 256 -c SHA256SUMS
```

`SOURCE.md` is repository-local provenance, not part of the original manifest.
Core consumes the response and subscribe samples; the write-ahead log (WAL)
and RunEnd storage samples are pinned for completeness, not as core storage formats.
