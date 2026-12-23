# Turn-system default reply compatibility samples

These files are for consumer compatibility checks before the writer is merged again.
They contain synthetic fixture data only, produced through broca's real in-process
`serve_connection` management route over framed duplex I/O. No live store, daemon,
account credentials or real provider was used. Replies are not copied from goldens.

## Reproduction and contract

The tracked producer test is
`default_delivery_grant_compatibility_samples_use_the_real_serve_path` in
Broca's `head_read_additions` tests. Set `BROCA_TURN_SYSTEM_SAMPLE_DIR` to an
output directory to save each request and frame body. The before build lacks
the `turn_system` writer change; the after build includes it. The published
fixtures replace the generated run IDs with same-width synthetic IDs.

The llm-runner 0.7.36 contract narrows delivery modes by caller and plan:

- **§4.3, lines 702–710:** `sender.modes` is the runner's supported delivery modes
  after `role.describe.delivery_order_modes` narrowing; a named sender's
  `idle_start` is included only with that plan flag. The rule is shared with
  `delivery_order::admit`, so discovery and admission cannot disagree.
- **§4.3, lines 718–725:** the effective plan governs the next send. The owner gets
  every mode the runner would accept from that owner and `interrupt: true`; a
  planless session reports a sender grant only to its owner.
- **§3, lines 131–140:** `delivery_order_modes` describes the modes the build can
  ever deliver, and describes the runner build rather than a session.

Consequently, when this writer advertises `turn_system`, it also belongs in the
owner's and an allowed named sender's head grant. It is not filtered out merely
because the current provider cannot deliver a system message; §9.7 governs the
per-request template-authority, provider and placement conditions and fallback.
The ownerless-legacy case retains broca's established permissive admission behavior.

## Exchanges and changes

Every request is byte-identical between `before/` and `after/`. All heads use the
default request `{"method":"session.head","params":{}}`.

| Stem | Caller/session | Intended response change |
| --- | --- | --- |
| `role-describe` | Default role discovery | `result.delivery_order_modes` adds `turn_system` after `tool_result` |
| `session-head-owner` | Recorded owner, plan present | `result.sender.modes` adds `turn_system`; `owner: true` and interrupt unchanged |
| `session-head-granted-sender` | Plan-named sender, no flags | Adds `turn_system`; still excludes `idle_start`, no owner flag, interrupt false |
| `session-head-granted-starter` | Plan-named sender with idle-start and interrupt | Adds `turn_system`; permissions otherwise unchanged |
| `session-head-ungranted` | Unnamed caller, plan present | No semantic change; `sender` remains absent |
| `session-head-planless-owner` | Recorded owner, no plan | Adds `turn_system`; retains owner and interrupt flags |
| `session-head-planless-nonowner` | Non-owner, no plan | No semantic change; `sender` remains absent |
| `session-head-ownerless-legacy` | Legacy session with no recorded owner or plan | Adds `turn_system`; same permissive effective owner grant |
| `session-send` | Ordinary prompt to the ownerless legacy session | No semantic change; active send receipt has the same shape |

The change is a new **value in existing arrays**, not an additive response field.
Strict consumer enums/list validation must be checked with the actual after replies.
No test expectation was weakened: planless and unnamed callers still receive no
grant, flags are preserved, legacy admission is exercised by a real send, and the
reasoning-token/output-token assertions remain intact.

## Files, normalization and hashes

- `before/*.request.json` and `after/*.request.json`: exact JSON request bodies
  serialized as the real rig sends them.
- `before/*.response.json` and `after/*.response.json`: exact JSON response frame
  bodies, including `result`. **Use these raw files for reader checks.**
- `*.normalized.json`: comparison-only copies. They replace runtime-generated
  `lineage_id`/`incarnation`, `updated_at`, and the `run-sid-*` send receipt run id.
  The seeded `r1`, all grant modes/flags, all usage and other fields are retained.
- `semantic-diff.json`: independently checked comparison of all nine exchanges.
  After normalization, only the six specified mode arrays change; the other three
  replies are identical. All nine raw request pairs are identical.
- `SHA256SUMS`: hashes of every other file in this directory, including this README,
  the raw exchanges, normalized comparison copies and semantic diff. The checksum
  file intentionally does not hash itself.

Verify the package from this directory with:

```sh
sha256sum -c SHA256SUMS
# macOS alternative:
shasum -a 256 -c SHA256SUMS
```
