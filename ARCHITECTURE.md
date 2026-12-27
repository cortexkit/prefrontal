# Architecture

Prefrontal coordinates Fonsos, CortexKit's long-lived agents, under the [Subconscious](https://github.com/cortexkit/subconscious) daemon. `ck-prefrontal` (`crates/prefrontal-core-module`) serves `prefrontal`. Core sets up sessions, delivers the inbox and records work, asks, notices, boards and rooms.

`ck-striatum` ([Striatum](https://github.com/cortexkit/striatum)) picks each run's model and account. Core uses only the routing contract and defines its own request and response types for it.

Core runs no model and hosts no session: runners do. Tools come from tool providers, which core picks by declared capability, never by module name.

The code is in five crates, each depending only on those below it. `prefrontal-ground` holds worktrees, bus, settings; `prefrontal-runners` the runner client, plans, inbox, personas; `prefrontal-base` the work service; `prefrontal-campaign` Athena consults, spec campaigns and evidence gathering. `prefrontal-core-module` holds `ManagerRuntime`, which wires the areas together and implements their ports, and the `ck-prefrontal` binary. Base reaches campaign code only through hooks the top crate installs.

## Terms

- **Head:** a long-lived agent with an identity from Entorhinal. Core adopts it and owns its prompt, scope, inbox, board and delegated work.
- **Worker:** a session started for one job: a mason (edits code in its own git worktree), a sidekick reader, an Athena panel seat or a spec campaign seat.
- **Runner:** the module that hosts a session and calls the model (`llm-runner/v1`): Broca, or Thalamus (`thalamus-harness` for OpenCode 2, Claude Code and Pi).
- **Plan:** what core sends a runner for one session: tools, system text, step transforms, the senders allowed to write into it, and the model. Each item names its provider.
- **Scope:** the daemon's record of one session, its owner and agent, stamped on every route opened under it; providers trust the stamp, never a caller's claim.
- **Residence:** where a head runs now (harness and session address); every delivery goes there.
- **Inbox item:** something waiting for an agent: a result, answer, message, room post or notice.

## Reaching agents

- **Heads on a runner:** `runner_head.start` composes the head's plan and adopts its session; `runner_head.attach` adopts a Pi session a runner reports. A plan change waits for a step that rewrites the prompt cache anyway, or applies at once when the model sees no change; after `plans.apply_at_next_view_after_hours` it applies at the next Magic Context view. Code: base's `runner_head*.rs` and `fetch_plan/`.
- **Head configuration:** the person picks a persona's optional capabilities, flows and skills per head (`agent.configure`, `agent_configuration/`); the plan turns them into `head_selection` (`fetch_plan/head_selection.rs`).
- **Hiring:** `agent.hire` (`agent_hire.rs`) creates and starts a project or workspace head; heads propose hires and retirements with the `hire` tool.
- **Quick sessions:** a chat in a project folder that isn't a Fonso: no name, inbox, board or memory. The `session.*` ops (`quick_sessions/`) open, list and delete one on Model Runner or `thalamus-harness`, under a head scope with no agent and a session persona. Steps are stored by request key, so a retry repeats only unfinished ones.
- **Workers** run on the runner routing picks (`manager/substrate.rs`, `llm_runner_consumer/`), after core checks its declared capabilities.

## Delivery

Everything for an agent goes through the inbox (`crates/prefrontal-runners/src/inbox`, state in `crates/prefrontal-core-store/src/inbox`).
- Producers write items.
- The scheduler decides when a target takes a delivery, renders it and sends it to the target's residence.
- For a head on another computer, core hands peer and wake items over the NATS bus (`bus_handoff.rs`), and admits handoffs for heads held here.
- Claims, attempts and receipts are durable, so each item is delivered once across restarts.
- Do-not-disturb set by the person lets only the person through, plus reports of work begun while it is on. A head's own also lets news about its delegated work through. A move hold stops everything while a head moves, sleeps or its host restarts.

Core encrypts phone pushes (notices, `say`, `notify`) and hands them to Callosum, which alone holds the push key.

## Delegated work

- **The `work` tool** (`work_tool_runtime/`) launches, steers, waits on, shows and settles work items in the work graph.
- **A mason launch** gets a model and runner from routing, creates a git worktree (`worktree.rs`), composes the plan and starts it. `worker_liveness/` watches it and raises stall alerts. The head reviews the delivery (`delivery_review.rs`) and settles or rejects it, and core then reclaims the worktree.
- **Awaited work** (`awaited_work.rs`): a module or a background sidekick registers work a head or worker waits on. An open item holds the worker's stall alerts; progress and results arrive through the inbox.
- **Others:** sidekick lanes (`sidekick/`), Athena consults (`consult/`) and spec campaigns (`spec/`) run their seats as runner workers too.

## Store

Core owns one SQLite store in its module data directory. Only `prefrontal-core-store` runs SQL; the module calls its methods.
- **Connections:** one writer behind a lock (`with_conn`) and separate readers (`with_read`). Never hold the writer across a model or network call, git, a file scan or a history read.
- **Change feed:** every commit publishes the changed tables, which drives the apps' live views.
- **Migrations:** numbered files in `crates/prefrontal-core-store/migrations`. They run at boot before core answers health checks; test each with a representative fixture database first.

## The Alfonso apps

The apps read core's fleet, work, asks, notices, rooms and peer threads. Paired apps use Callosum attestation. Local desktop app operations require the daemon's `alfonso-desktop` stamp, issued to signed releases or builds trusted with `ck app trust`. Thalamus and Occipital own chat history.

## Where authority lives

- **Models, accounts and worker runners:** routing (Striatum).
- **Agent identity, projects and workspaces:** Entorhinal. Core keeps a replica.
- **Prompts:** core resolves `persona.material` internally and sends prompts as runner plan items. A head's persona comes from the installed catalog. The default worker roles in `role_base/` can be replaced by catalog roles (`catalog_package_persona/`, `persona/role/launch.rs`).
- **Tools:** each provider serves its own (AFT, Basal, Magic Context, Plexus, Cerebellum). Prefrontal serves only tools no provider has, plus web search for sidekick readers, which keeps its own budget.
- **Flows and their approvals:** Basal, once it advertises `flow-approvals/v1` (`flow_sinks/basal_authority.rs`).
- **Tool-permission asks:** Cingulate.
- **Business state:** the store that owns it.

`docs/README.md` indexes `docs/specs`; `docs/configuration.md` documents every setting.

## Shared rooms hub

New channels and meetings are ordered by the `HUB_ROOMS` JetStream stream. Every computer decrypts its room records and applies them to its own store. A record that can't be opened or breaks sequence marks the room `gapped` or `collided`; repair keeps it local or rebuilds (`room_hub/repair.rs`). Boards and existing local rooms are ordered by this computer's store.

## Moving heads

Entorhinal moves a head between computers under `agent-data/v1` (`entorhinal_routes.rs`). The source freezes the head's state and exports it through Engram (`agent_move/door.rs`). The destination imports and checks it, then writes the state, recomposes the plan and adopts the session (`runner_head_runtime/agent_move.rs`). `release` deletes the source copy; `abort` undoes either side.

Prefrontal also switches a head between harnesses on one computer (`harness_move/`): it holds deliveries while Magic Context and the runners carry the session over.

## Importing chats

The local desktop app imports existing harness chats as heads (`import.*`, `import_run/`). A durable driver works one row per chat, three at a time, and resumes after a restart. Each row creates the identity, starts the head, and has Magic Context, the runner and AFT carry the history.
