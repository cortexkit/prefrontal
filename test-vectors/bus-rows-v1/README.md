# Bus rows, v1

This directory holds wire samples captured from the real publishers and handlers
for prefrontal's bus rows. The outbox foundation creates the directory; each row's
implementation adds its samples before that row is announced as live.

Each publish sample records its subject, headers and exact payload bytes. New
outbox families use JSON Canonicalization Scheme (JCS) payloads and exactly three
headers: `Nats-Msg-Id`,
`Ck-Content-Digest` (the payload's SHA-256 in lowercase hex), and `Ck-Kind` (the
versioned event name). Existing outbox families retain their empty-payload
format: their headers identify stored content that the reader fetches separately.
KV samples record the bucket, key and exact value bytes;
watch samples record their request and emitted frames.

`SHA256SUMS` covers every sample file, not this README or the checksum file itself.

The [presence delivery watch samples](presence.delivery_watch/README.md) capture
the real management handler's snapshot and hint frames in `app-read-watch-v1`
format. They are management stream frames, not NATS events.

`board_changed.v1.json` records a real stored-board commit published and read back
on a local NATS server by
`bus_outbox_foundation::stored_board_commit_round_trips_board_changed_wire_sample`.
Its `body` string decodes to the exact payload bytes, without a trailing newline.
The fixture uses account `box_test` and agent `ag_board_sample`; the sequence is
the durable store change sequence, not the board room's event sequence.
Set `BUS_ROWS_SAMPLE_OUTPUT` to an output directory when running that test to
capture the received message again. A local round trip does not establish that
the production stream filter is provisioned or that the row is live.

The `agent_changed.*.v1.json` and `flow_install_changed.v1.json` samples are
captured by `bus_outbox_foundation::agent_and_flow_commits_round_trip_wire_samples`
on a local NATS server. The test uses the production identity snapshot, first
residence bind, identity page and template-instance writers, then publishes their
outbox rows. It covers `created`, `retired`, `merged` (both agents), and
`residence_moved`, plus a flow status invalidation. These events carry the same durable change
sequence as board changes; the two merge samples share a sequence but have
different message ids. No sample contains the agent's display name or residence.

Set `BUS_ROWS_SAMPLE_OUTPUT` when running that test to capture the received
messages into a directory instead of comparing them with the committed samples.
Without that variable, the test checks every received message against its sample.
Local captures don't show that production is set up: that the bus streams filter
these subjects, that each reading module has its durable consumer (the named
subscription JetStream keeps for it), or that those modules have handled the events.

`route_fact.v1.json` and `late_result_ready.v1.broca.json` are captured by
`bus_outbox_foundation::route_and_late_result_commits_round_trip_wire_samples`.
The test freezes a report and answers a Broca-held worker ask through the store's
production writers, then publishes and reads both messages back from a local NATS
server. The report id hashes the JCS array `[decision_id, run_id, report_kind]`;
the late-result sequence is the held result's AUTOINCREMENT sequence, not the
outbox sequence. The wake contains no answer text or call identity. Set
`BUS_ROWS_SAMPLE_OUTPUT` to capture these two samples again; without it the test
compares the received messages to the committed samples. These samples do not
claim that either production stream filter or reader has been verified live.

The `session_liveness.{active,idle,gone}.json` samples are captured by
`bus_outbox_foundation::session_liveness_kv_round_trip_wire_samples_and_placement_refresh`
from the real emitter and ordered KV writer on a local NATS server. Bucket names
come from the naming crate's `module_bucket_name` constructor. Each sample records
the bucket, key, KV operation (`PUT` or `DEL`), and exact value bytes as a string.
A session's key is `{harness}.{session id as lowercase hex of its UTF-8 bytes}`:
NATS keys allow only letters, digits and `-_/=.`, and session ids can hold other
characters (a Broca head adopted by name is `alfonso:head:<agent>`). Readers take
the session from the value's `harness` and `sessionId`, never from the key.
The active sample derives its project from the longest stored placement root;
the idle sample has no matching project after a placement refresh. Neither value
contains the session directory. When a session has no project, `projectId` is
`null`, never omitted. The gone sample records the empty-value delete
marker, not a value with a `gone` state. The bucket keeps history 1, with no TTL,
and the writer enforces the naming table's per-value byte cap.
`lastActivityMs` can be up to a minute behind while a session keeps its state and
project: a newer time alone is written only once it is a minute later than the
written one. Any other change is written at once, with the newest time.

`session_liveness.reconciled.json` is the `_reconciled` marker put from the same
test, and `session_liveness.reconciled.deleted.json` is the delete that starts a
later full pass. `_reconciled` is the exact literal key; a session key can't
collide with it, because the writer refuses a harness name that starts with `_`.
On each full pass (when the bus connects, and on the 60 s retry after a failed
write) the writer first deletes `_reconciled`, then deletes keys for sessions it
doesn't track, rewrites every live session, applies what changed meanwhile, and
puts `_reconciled` last, with `bootId` (this process's id) and `sessions` (the
number of session keys it wrote).
After any failed write it deletes `_reconciled` again before waiting for the retry.
A reader can trust the bucket only while the newest `_reconciled` entry is a put.
The sample shows `<process incarnation>` in place of the real `bootId`, which
changes with every process; the test checks the real value separately.

Set `BUS_ROWS_SAMPLE_OUTPUT` when running that test to capture the received KV
entries again; without it the test compares entries with these committed samples.
The local round trip does not establish that the production bucket is provisioned
or that Entorhinal has read it. The direct `projects.session_liveness` pushes remain
unchanged, including their opaque `canonicalRoot` transport field.

The `attribution_fact.{1,2,3,4,5}.v1.json` samples are captured by
`bus_outbox_foundation::attribution_facts_round_trip_wire_samples_and_read_recovers_a_dropped_event`
from real fact commits, the outbox publisher, and a local NATS server. Samples
1–3 show an adopted Agent Runner head, a Broca oneshot session, and its run;
4–5 show a historical oneshot session and run written by the resumable backfill.
Every session subject and every session parent includes its hosting `runner`.
The Claude Code head's session is the core `ses_<32 hex>` id used in the
`session.send` binding, not a Claude Code host UUID.
The `Nats-Msg-Id` is the fact's durable `fact_id` (`attr:<open id>:<seq>`), and `body` is
the JSON Canonicalization Scheme (JCS) encoding of the fact returned by
`attribution.read`, without a trailing newline.
The open id is the store handle's random 32-hex change-feed incarnation, not a
path or machine id. Each store open mints a fresh value, so a restored backup or
copied store cannot reuse ids issued after its snapshot. Existing facts retain
their published ids, including legacy `attr:<seq>` ids; paging still uses `seq`.
`seq` rises and has gaps: a new one is at least the recording time in milliseconds,
so that a restored store doesn't hand out numbers that a reader already has.
The samples normalize the open id to `0123456789abcdef0123456789abcdef` and
recompute the content digest after checking the real wire id, payload and digest.

The test drops one received attribution event while another EVENT family keeps
publishing, detects the gap in attribution's own sequence, and recovers the
missing fact through `attribution.read` before continuing. Set
`BUS_ROWS_SAMPLE_OUTPUT` to an absolute output directory to capture these samples
again; without it, the received messages are compared to the committed files.
These local captures do not claim that the production stream filter is present
or that Astrocyte has handled a live event.
