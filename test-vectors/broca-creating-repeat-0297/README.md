# An exact repeat of a chat's first message, refused by mistake

Recorded by Model Runner from its public version 0.4.297, with made-up data. Only the
plan of the first send names the model. The same send, repeated byte for byte, is refused
as a different message, although the first one arrived:

- `1-…`: right after the first turn ended.
- `2-…`: after another turn.

Each refusal comes with what `session.send_status` says about the same send: it was
delivered. So this refusal doesn't mean that the send's ID is spent.
