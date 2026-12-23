# External rooms samples, version 1

Requests and replies recorded from Chat Bots' real management handler, for Agent
Coordination to build its external room routing against. They are recorded on a route
bound the way the daemon binds Agent Coordination (unscoped `reserved:prefrontal`),
with local capture servers standing in for Slack and Discord. Nothing here was written
by hand.

- `operations.json`: the `chat.rooms`, `chat.room.read`, `chat.room.members` and
  `chat.room.post` operations. Each sample has the request as sent (with its `kind`) and
  the reply. A refusal is shown as `{"error": {"code", "message"}}`, which is how the
  management surface returns an error. The last sample, `rooms_incomplete`, is a listing
  on a separate gateway where Slack refuses the token's scope and Discord and Teams list
  normally, so its room placeholders are new.
- `chat-deliver.json`: the `chat.deliver` requests the turn pipeline sends for a channel
  mention and a direct message. The `room` and `message` members are present and
  `place` keeps only its `kind`, so no platform channel or conversation id leaves Chat
  Bots. A request without `room` and `message` is also valid.

Two values are normalized so the files are the same on every run:

- Room refs are random. Each distinct ref is written as a placeholder of the same shape
  (`sampleroomaaaaaaaaaaaaaaa` followed by one letter), in order of first appearance.
  The placeholders stay consistent within a file, so a message ref still starts with its
  room ref.
- `retry_at_ms` is the time of the run plus the platform's `Retry-After`, and is written
  as `1797000030000`.

The fixture people: Alice is linked to a CortexKit account and reads as `{"account"}`.
Bob (Slack) and Carol (Discord) are not linked and read as external authors. The
Fonso's own bot posts carry `bot` and `self`. No raw platform user id appears in either
file; the test that writes them checks that.

Chat Bots (module `wernicke`) records these files and tests them against its handler.
This folder is a copy; `SHA256SUMS` shows whether it was changed.
