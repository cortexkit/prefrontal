# Broca serializer run-awaits reader samples

The upstream README describes the real serializers, synthetic fixture inputs,
before/after scenarios, placement of `awaits`, and durable-control versus display
lanes. `auth-default-email.after.*` is an extra auth scenario: compare its existing
reader decisions with `auth-required.before.*`, not with a nonexistent before
file. The retry before bodies precede publication of the in-memory wait; the
past-floor and unknown-vocabulary bodies are additional cases, not pairs.

`SOURCE.md` records local provenance and is not part of the upstream manifest.
Verification may use `sha256sum -c SHA256SUMS` from this directory.
