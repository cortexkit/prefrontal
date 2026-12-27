# prefrontal documentation

> [!WARNING]
> **Alpha.** Prefrontal is in early development and is not yet released for general use.
> Breaking changes will happen between versions, including changes to its settings,
> stored data and interfaces. Pin an exact version if you depend on it.

The code in this checkout is authoritative. Source references name paths and, where useful, symbols to look up.

[The user guide](module/prefrontal.md) explains what Prefrontal does and how to set it up. The rest of this page is for people who work on the code.

## Orientation

[ARCHITECTURE.md](../ARCHITECTURE.md) and [STRUCTURE.md](../STRUCTURE.md) name the parts, who decides what, the entry points and where new code goes.

See [the workspace layout](../STRUCTURE.md#layout): `prefrontal-base` owns the work service, `prefrontal-campaign` owns campaigns, and `prefrontal-core-module` wires them into `ManagerRuntime` and the `ck-prefrontal` binary.

## Specifications

The specifications under [specs/](specs/) describe each feature. Use [specs/TEMPLATE.md](specs/TEMPLATE.md) for a new specification.

Work plane: [work-graph](specs/work-graph.md), [worker-lifecycle](specs/worker-lifecycle.md), [sidekick](specs/sidekick.md)

Coordination: [asks](specs/asks.md), [board](specs/board.md), [rooms](specs/rooms.md), [peer-messaging](specs/peer-messaging.md), [agent-registry](specs/agent-registry.md), [chat commands](specs/chat-commands.md)

Wakes and personas: [wakes](specs/wakes.md), [persona-catalog](specs/persona-catalog.md)

Runtime boundaries: [provider policy refusals](specs/provider-policy-refusal.md), [concurrency and time limits](specs/concurrency-prefrontal.md). Striatum owns the model routing contract.

Consults and harnesses: [athena-consults](specs/athena-consults.md), [spec-campaigns](specs/spec-campaigns.md), [gather-context](specs/gather-context.md), [harness-substrates](specs/harness-substrates.md)

Work verification and tool authoring: [spec campaign completion](spec-campaign-completion.md), [tool-prompt authoring](tool-prompt-authoring.md)

Wire contracts: [two-call fleet view](contracts/fleet-two-call.md), [phone notifications](contracts/phone-notifications.md), [changes during a move](contracts/changes-during-a-move.md)

Operations: [diagnostics](specs/diagnostics.md) (disk-write census, CPU profiler, and the watchdog for stalled requests)

## Testing

[Real-daemon test isolation](testing/e2e-isolation.md) and [test fleet executable placement and lifetime](testing/test-fleet-processes.md) describe how the tests run and stop their daemons.

## Configuration

[configuration.md](configuration.md) lists every setting and environment variable with its default.
