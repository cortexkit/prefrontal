# Agent registry

## Purpose
The registry keeps an agent's identity stable when its name or residence changes. Agent settings and queued deliveries can stay on record even when the agent has no live session.

## Vocabulary
Agent id: the stable primary key of an agent row and its active name claim. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `agent_identity_replica_agent`, `agent_identity_replica_claim`)
Display name: the NFC-normalized and Unicode-trimmed spelling preserved in `agent.name`; lookups use the case-folded normalized claim. (`crates/prefrontal-core-store/src/agent_registry.rs`)
Residence: an optional machine, harness, address JSON, epoch, and state tuple that is all present or all absent. (`crates/prefrontal-core-store/src/agent_registry.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `agent_residence`)
Dormant: a live agent with a null residence. The [fleet contract](../contracts/fleet-two-call.md) distinguishes this from a missing core row.
Residence flip: a durable phase machine that moves or materializes residence and may complete, quarantine, or fail. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `residence_flip`)
Machine binding: a local or remote trust row with pairing state and a separate rebind generation. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `machine_binding`)
GitHub identity: either an App identity with credential reference and coauthor line or a user token identity with login and credential reference. (`crates/prefrontal-core-store/src/agent_registry.rs`)

## Surfaces
- Registry queries are `agent.resolve`, `agent.resolve_name`, `agent.list`, `agent.avatar_read`, `agent.peer_roster`, and `agent.github_identity`. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
- Registry mutations are `agent.create`, `agent.deliver`, `agent.rename`, `agent.update_tag`, `agent.set_labels`, `agent.set_avatar`, `agent.set_github_identity`, `agent.update_wake_policy`, `agent.dispose`, `agent.merge`, and `agent.import`. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
- `fleet.status` is a separate manager query, with `fleet.status_watch` for per-field patches. It returns core-owned residence, board, running `work` counts (including campaigns) and pending-user-ask projections, plus each resident session's in-memory `activity` (`busy`/`idle`/`unknown`) and `activityAtMs` from its turn events, with an opaque unchanged token; clients join it to Entorhinal `agent.fleet_identity`. (`crates/prefrontal-base/src/fleet_status.rs`)
- The daemon supplies caller identity on bound routes. Prefrontal does not mint signed agent assertions or expose an assertion public-key query.

## State
- The registry tracks name, role, scope, persona, wake policy, GitHub identity, residence, generation, timestamps, and terminal history. The person's Sleep hold is tracked separately in the inbox. (`crates/prefrontal-core-store/src/agent_registry.rs`, `crates/prefrontal-core-store/src/inbox/dnd/claims.rs`)
- `agent_name_claim` is a read-only view over `agent_identity_replica_claim`, which retains released history and permits one active normalized claim per namespace and one active claim per agent. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `machine_binding`, `agent_delivery`, `residence_flip`, and `agent_registry_activation_marker` hold machine authority, ordered delivery, restart recovery, and cutover state. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Avatar state is the atomic `(genome,type,version)` triple on the agent row and participates in the generation watermark. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `agent_identity_replica_agent`)
- Labels are a non-null JSON array. Changes advance the agent's generation watermark. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `agent_identity_replica_agent`)
- Shared `wake_policy` rows implement the global, workspace, project, and agent scope ladder. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)

## Lifecycle
1. Creation normalizes the name, validates role and residence shape, inserts the agent and active claim atomically, and starts generation at the stored row version. (`crates/prefrontal-core-store/src/agent_registry.rs`)
2. Rename writes a new claim and releases the old claim in one transaction; disposal and merge preserve terminal rows and release active names. (`crates/prefrontal-core-store/src/agent_claims.rs`)
3. Labels trim Unicode whitespace, enforce count and scalar limits, and reject case-insensitive duplicates. (`crates/prefrontal-core-store/src/agent_registry.rs`)
4. A residence flip advances through prepared, source drained, source revoked, destination minted, destination materialized, and terminal phases. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
5. Restart recovery expires bounded deliveries, resumes nonterminal flips, then retries queued deliveries in committed order while blocking later deliveries behind a failed target. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
6. An agent's GitHub identity is recorded with `agent.set_github_identity`, from an operator session or the agent's own session. The vault creates GitHub Apps, not Prefrontal.

## Invariants
- Names are normalized the same way everywhere. Tests: `normalization_pipeline_pins_nfc_case_fold_trim_and_scalar_order`, `nfc_case_fold_and_trim_each_create_claim_collisions`. (`crates/prefrontal-core-store/src/agent_registry/tests.rs`)
- Claim atomicity is pinned by `concurrent_contenders_have_one_committed_winner_and_one_typed_loser` and `create_crash_windows_roll_back_agent_and_claim_together`. (`crates/prefrontal-core-store/src/agent_claims.rs`)
- A residence move can't mix two pairs or change a finished one. Test: `residence_flip_checks_pair_quarantine_and_restrict_terminal_fields`. (`crates/prefrontal-core-store/src/agent_registry/tests.rs`)
- Setting a picture or labels is atomic and raises the generation. Tests: `avatar_starts_absent_and_setter_stores_atomic_triple_with_generation_bump`, `labels_default_empty_and_replace_atomically_with_generation_bump`. (`crates/prefrontal-core-store/src/agent_registry/tests.rs`)
- GitHub variants are pinned by `github_identity_round_trips_both_kinds_and_null_clears`. (`crates/prefrontal-core-store/src/agent_registry.rs`)

## Failure modes and recovery
- Invalid names produce typed empty, too-long, or disallowed-codepoint errors and are never truncated. (`crates/prefrontal-core-store/src/agent_registry.rs`)
- Graceful flip refuses an active source, transient probes remain recoverable, and divergent source tails quarantine before the residence pointer moves. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
- Dormant and sleeping deliveries remain queued until recovery can contact a live residence or TTL expiry creates a bounce. (`crates/prefrontal-core-store/src/agent_registry.rs`, `crates/prefrontal-runners/src/agent_registry_ops.rs`)

Dormancy and sleep are projections, not extra persisted residence states. See the
[configuration reference](../configuration.md) for the registry and wake settings.
On runners that support chat holds, Wake also releases a hold carried by the chat, including one brought from another computer.
Messages queued in the runner can then continue on their own, without a resend. Do-not-disturb does not hold the runner's chat.
