# Broca service-tier reply samples

The ten JSON files are unmodified. `SHA256SUMS` pins them, and its own
SHA-256 is
`3f3f556c5ec372cab80ac69059c584295914987f1034146461eb169cd1c53277`.

| File | Contents |
| --- | --- |
| `run.result-stated.json` | Completed result: requested fast, provider reported standard. |
| `run.result-absent.json` | Completed result: requested fast, provider did not report a tier. |
| `run.result-conflicting.json` | Completed result: requested fast, provider reports disagree. |
| `run.status-stated.json` | Status counterpart of the stated result. |
| `run.status-absent.json` | Status counterpart of the absent result. |
| `run.status-conflicting.json` | Status counterpart of the conflicting result. |
| `role.describe.json` | Runner declaration with the `service_tier` capability and provider tier levels. |
| `unsupported-level.json` | `invalid_params` error body identifying an unsupported `service_tier`. |
| `compaction-tier-change-ride.json` | Compaction request payload caused by changing to fast tier. |
| `fast-request.json` | Provider-side streaming request using priority tier; reference only, not a runner reply. |

`service_tier_applied` records the requested non-standard tier. The optional
`service_tier_served` is present only when provider reports agree. Generation
entries can retain individual provider tier reports even when they conflict.
