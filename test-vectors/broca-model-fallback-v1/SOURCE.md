# Broca model fallback reader samples

These six JSON files are byte-for-byte copies of the before/after samples
produced by Broca's real
`broca_wire::SessionReadResponse` and `history::read` display serializers in
`store_actor::entries_comparison::model_fallback::refused_reply_exposes_recorded_model_fallback_on_read_and_history`.

`SHA256SUMS` is copied unchanged and pins all six.

Each sample contains the same four message bodies. Independent scratch sessions
make timestamps, message IDs, incarnations and other identity metadata differ
between before and after; comparisons must not assume those fields match. The
default `session.read` omits the fact, whereas display-facts read and display
history add `model_fallback` only to the final assistant entry. All message
content parts in these samples are ordinary text.
