# Template instance lifecycle: copies without an end

`lifecycle.json` captures the v1 notices and `events_get` replies for an ongoing
copy (created, extended to a new version, rescheduled, and ended) and a dated
copy (created and expired), along with a `flow.instance.live` snapshot. The
notices travel through JetStream; their body digests bind the exact JSON returned
by `events_get`. `expires_at` is present and null on the ongoing copy, and a
timestamp on the dated copy.

Generate the capture with `BASAL_WRITE_VECTORS=1 cargo test -p basal-module
--test module_events ongoing_lifecycle_notices_bodies_and_snapshot_match_vectors`
using `nats-server` as for the other lifecycle tests. The test compares the
generated capture with the checked-in bytes when `BASAL_WRITE_VECTORS` is unset.
