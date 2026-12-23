# Tool-prompt authoring standard

A tool description is an interface for an agent deciding whether and how to reach for a tool. It is not an implementation note or a second schema.

## Teach the agent what the schema cannot

Every sentence should change a decision the agent makes:

- **When to reach:** state the user-facing situation and the nearby alternative where this tool is the right choice.
- **Input shape:** explain grammar, combinations, defaults, and examples only when the schema cannot make them clear. Keep names and types in the schema.
- **Failure modes the agent owns:** call out rejected combinations, required follow-up actions, destructive consequences, and what to do after an error.
- **Output handoff:** explain how to interpret a result or which tool to call next when that is not obvious from the wire shape.

Prefer short, concrete rules over machinery. Do not describe routing, caches, retries, storage, daemon boundaries, internal classes, or lifecycle mechanics unless the agent must act differently because of them. A sentence that merely restates a field description or function name is probably redundant.

## Keep scar tissue next to the code

When a line exists because of a production incident, hallucination, or compatibility trap, keep the incident rationale in a plain code comment beside the description string. Do not turn the description into an incident log. The comment protects the line from a future cleanup while the description remains focused on the agent's decision.

Before changing a description, check its call sites and failure behavior. Keep one description stable enough for prompt caching, and make the schema carry types, requiredness, bounds, and field-level descriptions. A good description says why, constraints, and next action; the schema says what can be sent.
