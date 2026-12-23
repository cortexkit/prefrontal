# Worker notify v1

`samples.json` is captured from the real `notify::call` handler with a migrated
scratch store and attested worker and head scopes. It covers each severity, an
urgent-hourly lowering, withdrawal of the still-undelivered `progress` key, and
the sanitized text held for the head. The resolve reply confirms withdrawal, so
the head will not receive that pending notice.
Only random inbox item identifiers are replaced by `<item-id>`; reply text,
attention, replacement keys and rendered notice text are not normalized.

Regenerate locally from the repository root (the test writes tracked samples):

```sh
UPDATE_WORKER_NOTIFY_SAMPLES=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(/worker_notify_real_handler_samples/)'
```

Verify without regeneration:

```sh
cargo nextest run -p prefrontal-core-module --lib -E 'test(/worker_notify_real_handler_samples/)'
cd test-vectors/worker-notify-v1 && shasum -a 256 -c SHA256SUMS
```

The test compares fresh handler output against the pinned bytes and recomputes
`SHA256SUMS` from that output, not from the sample file being checked.
