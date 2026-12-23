# Chat import owner request bodies

These are synthetic JSON frame bodies produced by the import request builders.
They contain no live session data and do not include daemon route metadata.
The identifiers and folder are illustrative; replay through a decoder does not
require them to name existing resources. Replaying the effects themselves
requires the matching fixture state in the owner.

| Files | Route |
| --- | --- |
| `import.{project,check,run}.request.json`, `preflight-import.check.request.json`, `omp-import.run.request.json` | Magic Context `mc-import/v1` internal service |
| `import.{prepare,install,install_view}.request.json` | Thalamus management |
| `compose-role.describe.request.json` | Thalamus management, on the same scoped route as host start |
| `harness.host_start.request.json`, `session.adopt.request.json` | Thalamus management, Prefrontal head scope, installed `opencode2` session |
| `omp-session.install_view.request.json` | Model Runner management, Prefrontal head scope, staged `broca` session |
| `record-resolve.request.json` | Entorhinal Projects resolve for the frozen project root |
| `agent.register_session.request.json`, `omp-agent.register_session.request.json` | Entorhinal session registration |

Preflight Check runs before Create and omits the destination IDs. The other
Check sample is for rows that already have an agent. The Thalamus install
request carries the preparation ID returned by `import.prepare`.

Compose reads the runner's `role.describe` and fetches a plan from the
available providers. Those preflights depend on the catalog, not on a fixed
import RPC shape. The start and adopt samples use an already composed plan.
SyncBinding and AwaitFirstSend are local and have no request body.

`SHA256SUMS` covers the JSON files. To regenerate, set
`RECORD_IMPORT_REQUEST_SAMPLES=1` when running the filtered Rust test
`runner_head_runtime::import_run::tests::real_owner_request_samples`.
