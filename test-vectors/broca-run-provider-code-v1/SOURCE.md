# Broca run error provider-code compatibility samples

The samples are copied from Broca. `SHA256SUMS` covers all 56 bodies and the
README, not this provenance note. The README records the
storage implementations, serializer provenance, and exact byte-change
ledger. Each body is raw JSON, without an added newline. Before and after runs
have independent cursor identities and timestamps; those differences are not
provider-code semantics.

The scenarios are codeless permanent and transient terminal errors and an
authentication pause, on both legacy and new storage. The intended new codes are
`provider_error`, `transient`, and `auth_required`, respectively. Existing finer
`provider_subcode` diagnostics are not renamed. New storage also adds `awaits`,
which names the party responsible for any continuation: permanent endings await
`nobody` (no continuation is expected), and transient endings await `caller`
(the caller decides whether to try again). Core's readers do not use this field
to override the run's terminal state or error classification.
