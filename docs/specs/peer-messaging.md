# Peer messaging

Status: shipped. (`crates/prefrontal-runners/src/runner_head_tools.rs`, `catalog_tools`)

## Purpose
Peer messaging lets a head find registry peers, send asynchronous cross-project messages, and inspect a session-authorized inbox. Core serves the tools and resolves peers from the live registry. (`crates/prefrontal-runners/src/runner_head_tools.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)

## Vocabulary
Registry address: `agent` or `agent_id`, resolved to stable identity before residence is considered. (`crates/prefrontal-core-module/src/dispatch.rs`)
External address: `external: {session_id,harness?}` for a target without registry identity. (`crates/prefrontal-core-module/src/dispatch.rs`)
Session address: the older top-level `session_id`, still accepted. (`crates/prefrontal-core-module/src/dispatch.rs`)
PMID: the durable peer message id returned by enqueue and used by `reply_to_pmid`. (`crates/prefrontal-core-module/src/dispatch.rs`)
Inbox scope mismatch: a message addressed to the current session but stored under another project scope. (`crates/prefrontal-core/src/peer_messages/types.rs`)
Dormant agent: a live registry row without a contactable residence; stable addressing queues delivery rather than refusing it. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-store/src/agent_registry.rs`)
Delivery urgency: `low`, `medium`, or `high`; unknown or absent values normalize to medium. (`crates/prefrontal-core/src/peer_messages/types.rs`)

## Surfaces
- `peer_list` lists live registry agents. Optional `scope` is `workspace` (default: the caller's workspace), `outside` (registry agents in other workspaces), or `all`; an unknown scope is refused by name. Optional `query` keeps agents whose name or tag contains it, case-insensitively. Rows for agents outside the caller's workspace show their workspace. Non-registry sessions never appear. A row whose turn waits for its account says `stopped for …` with the reason instead of `busy`. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-runners/src/agent_registry_ops.rs`, `peer_list_roster_for_project`)
- `peer_send` accepts an address or `reply_to_pmid`, message, urgency, and optional stable `send_id`. An explicit address alongside a reply must resolve to the same recipient. The tool supplies the route-bound sender session, harness, and project to enqueue. (`crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)
- `peer_inbox` supports `list`, `read`, and `discard`; reading marks the message. All operations use the route-bound recipient session and project. (`crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `crates/prefrontal-core-module/src/runner_head_rooms.rs`)
- The runner-head tools act as the authenticated head selected by the route, not an identity supplied in arguments. (`crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `route_as_head`)
- The only wire operation is `peer.enqueue_message`; an agent reads and clears its inbox with its own tools. No operation claims a message or reports its delivery: the inbox does both inside core. (`crates/prefrontal-core-module/src/dispatch.rs`)
- The module manifest collects peer operations from `dispatch::manifest_operations` and deduplicates names. (`crates/prefrontal-core-module/src/dispatch.rs`)

## State
- `peer_messages` stores envelope identities, body, urgency, claim, delivery, read, discard, error, and attempt state. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `recipient_agent_id` lets inbox reads survive project-scope changes and residence rotation. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `peer_messages`)
- Registry delivery acceptance creates the inbox row in the same transaction and permits null transport coordinates for dormant agents. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `peer_messages`, `agent_delivery`, `crates/prefrontal-core-store/src/agent_registry.rs`)
- `agent_delivery` is the ordered durable queue for registry recipients; bounded fields include sender, queued time, expiry, attempts, bounce time, and failure reason. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `external_peer_delivery` stores pure-external transport coordinates, expiry, state, and one-shot bounce state. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)

## Lifecycle
1. Address decoding rejects conflicting registry and external modes, requires matching `agent` and `agent_id` when both are supplied, and treats residence absence as dormant transport state. (`crates/prefrontal-core-module/src/dispatch.rs`)
2. `reply_to_pmid` resolves the stored sender first. A matching explicit address is accepted; a different recipient is refused. A missing PMID is reported before resolving a supplied address. (`crates/prefrontal-core-module/src/dispatch.rs`)
3. A stamped envelope replies by `sender_agent_id`; a historical unstamped envelope tries current sender-session resolution and otherwise remains external. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
4. Registry sends mint or replay a PMID and enter `agent_delivery` regardless of current residence liveness. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-runners/src/agent_registry_ops.rs`)
5. Queue acceptance uses a request hash and sender identity as idempotency fences and writes the inbox row before commit. (`crates/prefrontal-core-store/src/agent_registry.rs`)
6. Deliveries to dormant agents stay queued until the agent has a live residence again. An inbox item for a live agent may be injected immediately unless a residence flip or delivery hold is in effect. (`crates/prefrontal-core-store/src/agent_registry.rs`, `crates/prefrontal-runners/src/inbox/family_c.rs`)
7. The daemon's stamp on the route decides the project scope, never the caller's directory. A request without a valid stamp is refused with `legacy_scope_unstamped`. (`crates/prefrontal-core-module/src/dispatch.rs`)
8. Pure-external sends derive recipient scope from the recipient session directory (agent residence, host session registry, or primary-session registry), never from the sender directory; a session none of them knows is refused with `external_session_unknown` instead of being queued. (`crates/prefrontal-core-module/src/dispatch.rs`)
9. Both registry and external queues use a 48-hour peer delivery time-to-live, and external tracking stores the expiry beside the message. A registry delivery and its inbox item count only time when the computer was on and awake and the recipient was neither held nor waiting for its account. The registry delivery and inbox item cannot expire in the first hour after startup or waking. (`crates/prefrontal-core-store/src/agent_registry.rs`, `crates/prefrontal-core-store/src/head_availability.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)
10. Expiry discards an undelivered external message and creates one durable high-urgency failure notice in the sender's original scope in the same transaction. (`crates/prefrontal-core-store/src/agent_registry.rs`)
11. Inbox list/read/discard scopes by the authenticated session and reports other project scopes without serving another session's messages. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/codemode_head_runtime.rs`)

## Invariants
- `a_runner_heads_peer_send_and_board_update_run_as_the_head` pins route-derived sender identity. (`crates/prefrontal-core-module/src/runner_head_tool_runtime_tests.rs`)
- Name-first registry addressing is pinned by `addressed_peer_name_queues_by_workspace_registry_identity`. (`crates/prefrontal-core-module/src/dispatch.rs`)
- Reply/address agreement is pinned by `reply_to_pmid_accepts_matching_agent_and_names_a_different_agent`; missing-PMID ordering is pinned by `missing_reply_pmid_is_resolved_before_a_supplied_address`. (`crates/prefrontal-core-module/src/dispatch.rs`, named tests)
- Retry idempotency is pinned by `duplicate_send_id_replays_return_original_pmid_without_second_row`. (`crates/prefrontal-core-module/src/dispatch.rs`)
- Dormant queueing is pinned by `mc_specimen_unavailable_residence_queue_and_idempotency_mutation_proof` and `deliver_to_a_dormant_agent_queues_instead_of_panicking`. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-store/src/agent_registry/tests.rs`)
- Session inbox authority is pinned by `list_inbox_for_recipient_does_not_serve_a_different_session_in_the_same_directory`. (`crates/prefrontal-core-store/src/peer_messages.rs`)

## Failure modes and recovery
- Address decoding and registry lookup return typed refusals rather than guessing a target. Conflicting reply recipients are refused, and the compatibility session form is admitted only when its retirement switch permits it. (`crates/prefrontal-core-module/src/dispatch.rs`)
- Registry delivery TTL expiry creates a durable sender bounce with `delivery_ttl_expired`. (`crates/prefrontal-core-store/src/agent_registry.rs`)
- When the recipient's inbox retires the item carrying a registry delivery as `undeliverable`, the sender gets its bounce at once, with `delivery_attempts_exhausted`, instead of at the TTL. (`crates/prefrontal-core-store/src/agent_registry.rs`, `crates/prefrontal-core-store/src/inbox/attempt.rs`)
- When the recipient lives on another computer, that computer's acceptance settles the sender's delivery: it means handed over, not delivered. If the accepting computer then gives up on the message, it sends the sender the same bounce through the same hand-off. (`crates/prefrontal-core-store/src/agent_registry/received_bounce.rs`)
- Recovery skips sleeping, flipping, or still-dormant targets and retries later without dropping their queue. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)
