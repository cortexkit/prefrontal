# rich-ui-carrier/v1: the rich-UI carrier on core's session scopes

These samples are the scope records core sends the daemon in a full `scope.sync`, captured through the scope owner's real path: the `catalog.list` read, carrier resolution (`rich_ui_carrier::choose_carrier`), the per-session listing (`rich_ui_carrier::listing`, then `add_carrier` into the record's carriers), and the record build. Every row is synthetic and deterministic: a fresh SQLite store with one head and the workers each sample names. There are no live-store contents. The phone app can pin the JSON bytes with `SHA256SUMS`; the paths are relative to this folder.

Each session's tools are read through core's own projections. A head's tools come from its registered catalog (`catalog_tools`: `module_id`, `name`, `capabilities` on each tool). A worker's tools come from its accepted plan's `composition.providers` (`remember_sent_plan`, then `sent_plan_tools`, the in-memory plan store the manager runtime reads first). The head-tools relay that records which snapshot a head calls with is not part of these captures.

## Rules

- **Which module.** The carrier is found by capability only, never by module id. It is the one `catalog.list` module whose `capabilities.provides` includes `rich-ui-carrier/v1` and that carries `nonce_verified: true`. With no such module, nothing is listed. With two or more, none is listed, and core logs one warning naming them all. These samples call the carrier `occipital`; any verified module id works the same way.
- **Unreadable catalog.** While `catalog.list` fails, the carrier is undecided. A scope keeps the rich-UI entry it was last synced with (merged under the one-entry-per-principal rule below), and a scope that listed none gains none. The next readable catalog decides.
- **On which scopes.** A head, worker, Spec V2 or codemode-run scope lists the carrier when its session holds a tool tagged `tool.view/v1` or is granted the `show_ui` tool. Tags are compared as exact strings: `tool.view/v2` and `x:tool.view/v1` do not count.
- **Which targets.** The runner module hosting the session comes first, when core knows it. Core knows the runner only for Broca sessions (`broca`); OpenCode and Pi sessions have none recorded yet, so only providers are targeted and core logs that once per scope. Then come the modules serving a `tool.view/v1` tool or `show_ui`, sorted, each once. The carrier never targets itself: when it serves `show_ui`, a scope granted only `show_ui` targets the runner alone.
- **Limits.** One carrier entry may name at most 16 targets (`MAX_CARRIER_TARGETS`), the runner included. Over the limit, core adds no rich-UI entry to that scope and logs the count. With nothing left to target (no known runner, and the carrier serves every view tool itself), core adds no rich-UI entry either. In both cases a carrier entry for the same module that the scope holds for another reason stays as it is.
- **One entry per principal.** When the carrier is already listed on the scope for another reason, its entry is widened with these targets instead of being added a second time. If widening would pass the limit, the entry keeps its own targets.

The carrier entry has the daemon's `ScopeCarrier` wire shape: `{principal: {kind: "reserved", module_id}, targets: [module ids]}`. It sits in the record's `carriers` beside the carriers the scope already has.

## Sample shape

```
{ capability: "rich-ui-carrier/v1",
  catalog_list: { modules: [catalog.list entries] } | { error: string },
  scopes: [ { scope: "<scope N>",
              session: { kind: "head", harness, bound_session } | { kind: "worker", harness, task_id },
              tools: { head_catalog: [tools] } | { plan: { composition: { providers: [...] } } },
              hosting_runner: string | null,
              carriers: [every carrier on the sent record, in order],
              rich_ui_carrier: the carrier's entry from `carriers` | null } ],
  log: [core's rich-UI log lines from that sync] }
```

Scope refs are minted fresh by each store, so `scope` and the log lines name each scope by a stable label instead.

## Files

- `head-view-tool.json`: a Broca head whose own catalog includes `charts.plot`, tagged `tool.view/v1`, and a plain `aft.read`. The carrier is listed with targets `["broca", "charts"]`: the hosting runner, then the view provider. `aft` is not targeted for its untagged tool.
- `worker-plan-show-ui.json`: a Broca worker whose accepted plan grants `show_ui` from a module other than the carrier (`board`) and a plain `aft.read`. Targets are `["broca", "board"]`.
- `ambiguous-catalog.json`: two verified modules declare the capability. The Broca head holds a view tool, but no scope lists a carrier, and the log names both claimants.
- `catalog-unreadable.json`: `catalog.list` fails on the first sync. The Broca head holds a view tool, but it gains no carrier.
- `opencode-head-no-runner.json`: an OpenCode head with a view tool. Core records no runner for it, so the targets are the providers alone (`["charts"]`), and the log says so.
- `target-cap.json`: two Broca workers. `<scope 1>` is granted view tools from 15 providers: with the runner that is exactly 16 targets, and it is listed. `<scope 2>` is granted view tools from 16 providers: with the runner that is 17, so it lists no carrier, and the log gives the count.
- `carrier-serves-show-ui.json`: a Broca worker granted only `show_ui`, served by the carrier itself. The carrier does not target itself, so the targets are `["broca"]`.

## Reproduce

From the repository root, on a machine with the pinned Rust toolchain:

```sh
UPDATE_RICH_UI_CARRIER_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(/rich_ui_carrier_vectors_match_real_scope_sync/)'
cargo nextest run -p prefrontal-core-module --lib -E 'test(/rich_ui_carrier_vectors_match_real_scope_sync/)'
(cd test-vectors/rich-ui-carrier-v1 && sha256sum -c SHA256SUMS)
```

Without the update variable, the test rebuilds every sample through the scope sync and compares the files byte for byte, including `SHA256SUMS`. `PRINT_RICH_UI_CARRIER_VECTORS=1` instead prints the generated map as base64 JSON, for carrying captures off a remote runner. The generator is `crates/prefrontal-runners/src/scope_owner/tests/rich_ui_vectors.rs`.
