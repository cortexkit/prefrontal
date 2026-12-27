# Core's `tool.stop_session` reply

Samples of what core answers when a runner asks it to stop everything an agent
started (tool-provider contract 0.15.3, `tool.stop_session`). The runner sends
the request on the agent's session-bound route after the user presses "Stop
everything"; apps see these items inside the runner's `session.stop_all` reply,
under core's provider entry.

Recorded from core's real handler by
`stop_session_pauses_worker_records_all_outcomes_and_replays_after_restart`
(set `CK_RECORD_CORE_STOP_SESSION=1` to re-record).

- `request.json`: the request, with the runner's `request_id`.
- `reply.json`: the first reply. Items are sorted by kind, then id:
  - `call`: a waiting `room_wait` call, `stopped`.
  - `campaign` and `consult`: `paused`, and they can be resumed. When the pause
    isn't confirmed within eight seconds, `could_not_stop` with a `reason`.
  - `sidekick`: running research, `stopped` (cancelled).
  - `worker`: a running worker, `paused` through the normal worker pause, so
    it stays reviewable and can be resumed.
- `repeat.json`: the same `request_id` sent again after a core restart. It
  returns the first reply byte for byte and stops nothing new.

Only work that may still be running is listed: finished workers, consults and
campaigns, and another session's work, never appear. `label` is short display
text, never a command line. A worker that finishes between the listing and the
pause reports `already_finished`; one whose host can't pause safely reports
`could_not_stop` with a reason.
