# Basal template contract fixtures

The [Basal template fixtures](https://github.com/CortexKit/basal) were exported
at revision `5937fce`, with the lifecycle sample refreshed from `70eab7be` to
include bound `params` in the live reply. The public fixtures use marked
synthetic agent IDs. The Python reproducer generated the instance ID vectors
from those inputs. The lifecycle sample uses the same instance ID derivation
and recomputes the SHA-256 of the canonical body carried by each notice and
lookup reply.

| Public fixture | SHA-256 |
| --- | --- |
| `lifecycle.json` | `111f39b707afa3341c2181581dc8edd4ba77d3dbea6a39964ef254d32669f95c` |
| `instance-ids.json` | `96a1bfc4c95e891cda30bee3c546b687f553a80b2edd96e87a83811f1491860a` |
| `generate.py` | `bc8be7b59c39a6870302851480929b708bcfe8bd0d4af013f8a7b6a024c59b13` |

The final `docs/templates.md` was read from the same export and had SHA-256
`efee3562e628932a5e388760d0e97ea74273ac3ac0aa90863e5022047f6ddccf`.
The fixture checksum test checks the exact public files against these values.

## Lifecycle transport

`lifecycle.json` contains captured NATS subjects, headers and empty payloads,
plus the real dispatcher's `events_get` and `flow.instance.live` request/reply
bytes. Tests decode those captures directly, including the expired event's
canonical params and the ended event after the live snapshot.

Lifecycle events are notices, not inline bodies. `Nats-Msg-Id` is
`<flow_id>:<seq>` and `Ck-Content-Digest` is bare lowercase SHA-256 hex. The
`events_get` reply's `body` is the **exact canonical JSON string** whose bytes
were hashed. Core verifies its canonical spelling, the echoed key/name, and the
notice/reply/recomputed digests before parsing and applying it. `published_at`
may be null while the publisher's local bus acknowledgement is pending.

Core drops stale sequence headers before fetching. `event_not_visible` retries
with the existing room-event lookup backoff for five attempts, then falls back
to `flow.instance.live`. `event_name_mismatch` is logged and dropped without
application. Digest mismatches remain unapplied and retry before reconciliation.
If the snapshot endpoint is unavailable, rows and pending notices are retained
for the slow retry. Event bodies are retained by basal for at least seven days.

## Instance ids and normalization

`instance-ids.json` includes supplied values, normalized values, canonical
parameter JSON, full BLAKE3 hashes and ids. Core checks UTF-8 byte-length framing
and preserves these ids and basal's normalized reply params. It does not
normalize caller values or derive ids in the production relay. Equivalent UTC
timestamp spellings have the same id; duration spellings such as `15m` and
`900s` remain distinct. Integers use JavaScript's exact range, and timestamps
normalize to UTC `Z`, with exactly three fractional digits only when nonzero.

`generate.py` is Basal's independent Python reproducer with the public test
agent IDs. It requires the `blake3` package and writes `instance-ids.json`.

The Basal flow-runner module validates one-shot schedules and ends each instance
when its one-shot run finishes.
Core treats its ended notice as termination, not expiry, and relays
`param_out_of_bounds` for a repeat or reopen with a past timestamp unchanged.
`flow.instance.end` replies are `{flow_id, ended}`, including `ended: false` on
repeat. Expired digest writes retain `sink_instance_expired` with
`{flow_id, expires_at_ms}`; ended/revoked writes retain `sink_flow_not_installed`.

`prose-shapes.json` retains only illustrative instantiate/end shapes where no
captured operation bytes were provided. Lifecycle-reader and reconciliation
coverage uses the provider captures above, not those illustrative shapes.
