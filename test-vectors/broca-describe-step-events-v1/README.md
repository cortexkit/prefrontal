# Broca `role.describe` step-events compatibility samples

The after sample adds the `step_events` capability and
`"step_events":{"granularity":"per_attempt","history_key":"step_ref"}`.
Nothing else changes. These are captured producer bytes, not fixtures to
regenerate in core.

Verify from this directory with `shasum -a 256 -c SHA256SUMS`:

```text
2b0c12edf930a42f049665f1ab6f3c84d1c913a5a7beb5e5247a5f798107df85  after-role-describe.json
b7ab050d2afb45fd99b94af8d8c9d8ad0b2b409ed37f8703de6f65cf671dd8e8  before-role-describe.json
```
