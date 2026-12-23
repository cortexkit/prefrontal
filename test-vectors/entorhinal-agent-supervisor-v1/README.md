These bytes are copied from Entorhinal tag `agent-supervisor-v1` (commit
`e003b521`), without reformatting. The identity replica checks and applies the
published changes that set or clear a supervisor. The registry wire tests pin
the mutation replies and refusals, including the structured details.

Prefrontal relays `agent.set_supervisor` for a confirmed app request or while
finishing a hire that names a supervisor. The app handler test compares its
outgoing request bytes to these samples. Prefrontal learns the resulting
relationship from `agent.changes`, not the mutation reply.
