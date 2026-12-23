# Broca queued-admission refusal samples

Source: BROCA's live serve path, captured 5 Nov 2026 for the queued-admission
refusal fix: an account refusal after `idle_start` now finishes the send and
errors its run instead of leaving the queue pending. These four JSON responses
were copied unchanged with the supplied `SHA256SUMS`.

The `before` pair shows a queued send and its run still pending. The `after`
pair shows the same admission failure reaching `finished` / `error`, with
`routing_unavailable` retained as the run error's `provider_code`.

Tests unwrap only the serve response's `result` envelope before passing each
sample to core's production readers. Retry-timing and permanent-refusal tests
derive variants explicitly; those variants are not additional Broca captures.
