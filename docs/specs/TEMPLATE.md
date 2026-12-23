# <Feature name>

Status: <shipped | partial (name what is missing)>. Say what the code does today and cite the file and symbol, without line numbers. If this document and the code disagree, the code wins.

## Purpose
One paragraph: what problem this solves, for whom (operator, primary agent, worker, phone client, peer module).

## Vocabulary
Term: definition. Every noun used below with a precise meaning (ids and their prefixes, states, kinds). Include the exact wire spellings.

## Surfaces
- Tools (agent-facing): name, actions/params, what each returns. Cite the tool definition file.
- Subconscious wire operations: op name, kind (Query/Mutate), caller authority (registered scope, attested operator, authenticated module), params, reply shape, refusal codes. Cite dispatch arm and manifest registration.
- Configuration: keys consumed, with the file or op that sets them (link to docs/configuration.md rows).
- Events emitted/consumed (canonical events, wakes, push).

## State
Tables and columns that belong to the feature (name, purpose, key constraints, indexes, migration that introduced them), in-memory state and its lifetime, files on disk.

## Lifecycle
State machines and flows as numbered steps, with the transition owner named (which function, which transaction). Include what happens on daemon restart, host restart, and worker death at each step.

## Invariants
Each invariant with the test(s) that pin it (test name and file). Say so when an invariant has no test.

## Failure modes and recovery
What can go wrong, how it is detected, what recovers it (cadence, boot pass, operator verb), and what the operator sees.

## Limits
What the feature doesn't do. No plans or promises.
