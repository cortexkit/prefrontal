# Broca `send_ids` reader samples

With `send_ids`, opted-in display facts on
`session.read` and raw `session.history` add a top-level `send_id` beside `sender`
when known. `role.describe` adds only the `send_ids` capability. Default reads
are unchanged; an absent `send_id` remains unknown, including when `sender` or a
run id is present.

These are serializer **bodies**, not role wire envelopes. Test transports wrap
them in the existing `{"result": body}` envelope before calling real core wire
decoders. Both current write-ahead-log (WAL) and new-store bodies contain 15
ordered messages, seven with send ids after the change. Tests compare actual
before/after decodes, ignoring
only the separately generated store incarnation and head digest when comparing
snapshot identity; message content and all other existing fields must match.

Compatibility tests live in the owning core test modules and use
`broca_send_ids` in their names.
