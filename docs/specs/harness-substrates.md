# Harness substrates

## Purpose

Every worker (a mason, a sidekick lane, an Athena or spec seat, a one-shot call) runs on an `llm-runner/v1` runner: Broca, or Thalamus's Agent Runner (`thalamus-harness`) on one of its harnesses. Routing picks the runner and harness together with the model; prefrontal reads the pick, checks that the runner can host the worker, and records where the worker runs. (`crates/prefrontal-core/src/manager/substrate.rs`, `crates/prefrontal-runners/src/routing_cooldown.rs`, `crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`)

This page also covers the runner consumer that talks to the runner, and the status line. Session history belongs to the runners: they serve it to the apps and to operator tools (`session.read`, `session.history`).

## Terms

- **Placement** is the pair `{module, harness}` a worker runs on. A missing harness means the module's own name, and the default is `broca`/`broca`. (`crates/prefrontal-core/src/manager/substrate.rs` `WorkerPlacement`)
- **Substrate** is the older stored worker identity. New rows store `broca`; Older rows may hold `thalamus-opencode` (Agent Runner's OpenCode harness), or `opencode` and `pi`, which name no runner. (`crates/prefrontal-core/src/manager/substrate.rs` `WorkerSubstrate`, `stored_for_task`)
- **Completion kind** says how a worker's run ends: through a submit tool (masons, Athena and spec seats, the explore and map sidekick lanes) or with its final text (review lanes, classifiers, synthesizers, one-shot calls). (`crates/prefrontal-runners/src/routing_cooldown.rs` `CompletionKind`)

## Placement

Prefrontal asks routing with `route.select` (or `route.select_panel` for Athena and spec panels). One function maps each request's completion kind to the harness capabilities it needs: `submit_tool` or `final_text`, and always `plans`. They travel as `requirements.harness_capabilities`, so routing skips runners and harnesses that don't declare them. (`crates/prefrontal-runners/src/routing_cooldown.rs` `CompletionKind::harness_capabilities`, `v1_requirements`; `crates/prefrontal-runners/src/routing_panels.rs`)

The answer's `runner.module` and `runner.harness` become the worker's placement, stored with its model. A reply without a runner is refused rather than guessed. Prefrontal sends no `runners` or `harness` of its own: where workers run is routing's setting. (`crates/prefrontal-runners/src/routing_cooldown.rs` `broca_runner`, `crates/prefrontal-ground/src/routing_wire.rs` `RunnerModel::placement`)

Before opening a worker's session, prefrontal reads the chosen runner's declared capabilities and checks that it fits: every worker needs `plans`, and submit-tool work needs structured output. A runner that doesn't fit refuses that launch with `runner_capability_missing`, naming the runner and harness. Prefrontal doesn't pick a replacement itself. (`crates/prefrontal-runners/src/llm_runner_consumer/mod.rs` `require_worker_fit`, `crates/prefrontal-base/src/task_lifecycle/runner_calls.rs` `open_worker_runner`)

A placement stays with its worker: changing routing's settings affects later picks, never a running session or a recorded attempt.

## Runner consumer

The consumer uses six runner operations: `session.send`, `session.retract`, `run.cancel`, `run.status`, `session.read`, and `session.subscribe`. A send returns either an active `run_id` or a pending `submission_id`. Queued work is retracted by submission, active work is cancelled by run, and status can resolve a queued submission to its run. (`crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`)

Ordinary calls have a ten-second transport timeout. Subscriptions use a separate consumer connection, so a held-open stream can't use up the flow-control permit that sends, reads and status calls need. (`crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`)

After a restart, prefrontal can send the stored, frozen send request again and reattach to the durable run instead of routing again. (`crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`)

A launch records and dispatches the session's creation and first prompt, then returns `running` or `starting`. Completion is observed later, through run status, subscriptions and the worker's submitted result; the parent's call is not held open until the model finishes. (`crates/prefrontal-runners/src/llm_runner_consumer/runtime.rs`)

Raw prompts and replies are kept by the consult and manager ledgers, not in a second database inside the consumer. Terminal consult maintenance rolls up usage before it prunes raw attempt payloads. (`crates/prefrontal-campaign/src/consult/state.rs`, `crates/prefrontal-campaign/src/consult/runtime.rs`)

## Status line

Prefrontal keeps an in-process status holder. Nothing outside prefrontal writes to it: flow status sinks publish into it, and runner heads read their status line from its `global` and `project:<root>` scopes. Other modules, such as AFT, render their own status in their tool results. (`crates/prefrontal-ground/src/status_line.rs`)

Segments live in memory, expire by TTL, and resolve updates by transport connection epoch, then by publisher revision. The echoed publisher epoch tells a publisher whether its update landed; it grants nothing. Modules must match `[a-z0-9-]{1,8}`, scopes are `global`, `project:<root>` or `session:<id>`, and text over 200 characters is refused. Rendering sorts by module, then by global, project and session scope, and the 200-character line cap drops whole segments from the tail. (`crates/prefrontal-ground/src/status_line.rs`)

The status line is a quick glance, not lifecycle authority: read an expired or absent segment through the task, consult or runner records behind it.

## Failure behavior

- Routing finds no runner and harness that declares a request's needs: the selection is refused, and the worker doesn't start.
- Routing's pick doesn't fit the runner's declared capabilities: the launch is refused with `runner_capability_missing`. A mason's first start then fails its task; a consult seat marks that attempt failed for good.
- A runner's unknown finish reason counts as a crash. `TransformUnavailable` and `Paused` stay active, and are probed again.
- A status publisher outside the module, scope or text rules is refused. A stale epoch or revision is acknowledged without replacing the current segment.

## Test evidence

- `stored_placement_distinguishes_historical_host_rows_from_placed_workers` and `parses_only_canonical_substrate_names` pin which stored values name a runner. (`crates/prefrontal-core/src/manager/substrate.rs`)
- The routing replay tests pin that a worker selection sends no `runners` or `harness`, and that the selected runner and harness reach the placement. (`crates/prefrontal-runners/src/routing_replay_core_tests.rs`)
- The launch tests in `crates/prefrontal-runtime-tests/tests/runtime_tests/lifecycle/task_lifecycle.rs` pin `runner_capability_missing`. The consumer tests in `crates/prefrontal-runtime-tests/tests/runtime_tests/runner/llm_runner_consumer_thalamus.rs` and `crates/prefrontal-runtime-tests/tests/runtime_tests/runner/llm_runner_consumer_ephemeral_route.rs` exercise the Agent Runner path and ephemeral route cleanup.
- `revision_supersede_and_reconnect_epoch_order_are_lexicographic`, `ttl_expiry_and_absence_render_identically` and `mutation_proves_whole_segment_tail_drop` pin status-line ordering and bounded composition. (`crates/prefrontal-ground/src/status_line.rs`)

## Operational notes

To diagnose a worker, look in this order: the durable task or attempt, its stored placement, the routing decision that chose it, the live run on the runner, then the runner's own logs.

Prefrontal starts no harness process itself. The table `harness_instance` records host sessions and their folders. (`crates/prefrontal-core-store/src/harness_lifecycle.rs`)
