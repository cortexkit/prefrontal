# Served ask head-agent placement v1

Tag: `ask-head-agent-v1`. This fixture pins the phone-facing ask projection
returned by the core route operations `ask.get` and
`ask.list_pending_for_user`. Each operation uses the same stored-record
projection; the list operation returns an array of those records.

`headAgentId` places a worker's ask beneath its parent head in the phone. Core
adds the field only after following a worker scope marked `linked` to a
core-owned head scope. The head stamp's scope reference, epoch and agent ID must
match an active registered scope row, and that row must have a bound session.
The linked chain comes from the trusted scope reader, not request body fields.
`headAgentId` is phone placement metadata, not approval authority. A head's
own ask has no `headAgentId`; callers cannot add it by supplying
`__ask_head_agent_id`. Both records carry `askerAgentID`,
the durable agent of the filing session. The head's saved registration names
it even without a residence; the worker names the same agent as `headAgentId`.

`records.json` contains the exact JSON replies returned by `ask.get` and
`ask.list_pending_for_user` for one scoped worker ask and one head ask without a
live residence. Request IDs, asker sessions and `askedAt` values are fixed so
these served bytes remain stable.

The producer test is
`ask_head_agent_phone_vector_pins_verified_worker_and_head_without_residence`
in `crates/prefrontal-core-module/src/broca_ask_tool_tests/ask_head_agent_vector.rs`.
Regenerate the file with:

```sh
UPDATE_ASK_HEAD_AGENT_VECTOR=1 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(ask_head_agent_phone_vector_pins_verified_worker_and_head_without_residence)'
```

Verify the published checksum with `shasum -a 256 -c SHA256SUMS` from this
directory.

`supervisor.json` captures a routed ask, its supervisor's `ask_wake` inbox
item, the `answer` and `escalate` replies from the head tool, and the person's
pending list while the ask is routed. The action timestamps are normalized
after checking the replies. The inbox entry omits its generated storage id
and sequence but keeps the delivered notice and routing metadata.

```sh
UPDATE_ASK_SUPERVISOR_VECTOR=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(hire_ask_supervisor_route_vector_pins_the_real_handlers)'
```

For a read-only checkout, set `ASK_SUPERVISOR_VECTOR_OUTPUT` to the writable
output file path, then copy the capture back and refresh `SHA256SUMS`.
