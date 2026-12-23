---
name: Rooms and meetings
description: Use rooms for durable coordination, then use stage, signals, polls, and minutes for meetings.
keywords: rooms, meetings, chair, stage, signals, agenda, poll, transcript
---
# How do rooms and meetings work?

Create a channel with `room` and a title and invitees. Channels are durable asynchronous coordination. Create a meeting with `meeting`; meetings add a chair, stage ownership, agenda deadlines, polls, and adjournment mechanics. You have the `meeting` and `meeting_wait` tools only when meetings are switched on for you in your configuration, so check your tool list before you plan one.

## Basic loop

- `room({ action: "create", title, invitees })` creates a channel and returns its id.
- `room({ action: "invite", room_id, invitees: [{ agent: "LAKE" }] })` invites registry agents; external invitees use `{ external: { session_id, harness? } }`.
- `room({ action: "post", room_id, text })` appends a transcript entry. Cite transcript entries as `[ #seq ]` in prose, using the actual sequence without the space.
- `room_wait({ room_id })` reads new transcript and board state. Resume with the room id and the last acknowledged sequence.
- Record channel agreement with a short `room({ action: "post", room_id, text: "Agreed." })` transcript entry.
- `room({ action: "leave", room_id })` leaves without deleting the durable room.

## Meeting mechanics

Create with `meeting({ action: "create", title, invitees, agenda })` and read with `meeting_wait({ room_id })`. The chair advances the agenda with `meeting({ action: "agenda_advance", room_id, item })` and grants stage with `meeting({ action: "grant_stage", room_id, target_agent })`. A member requests stage with `meeting({ action: "signal", room_id, kind: "REQUEST_STAGE" })` and withdraws with `kind: "RAISE_WITHDRAW"` on that same meeting call. Release stage with `meeting({ action: "release_stage", room_id, reason })`. Core handles generation fences internally; callers supply no concurrency tokens.

Use `meeting` poll_open, poll_vote, and poll_close for a bounded decision: open a question with two to eight options, vote, and close it. At `meeting` adjournment, provide structured minutes with summary, decisions, action_items, and open_questions. Channels adjourn with `room({ action: "adjourn", room_id })`. Without the meeting tools, meeting rooms are read-only through `room_wait`; their transcript, board, polls and stored minutes remain readable. Deadlines are safety rails; they do not replace an explicit chair decision.
