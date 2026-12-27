# A message that waits in Model Runner for an account with room

Recorded by Model Runner's serving code, before its release. A message sent with
`wait_for_account` finds its account at its limit, so it waits in the queue without a run.

- `01-pending.json`, `02-repeat.json`, `03-status-before.json`, `05-reopened.json`: the answer to
  the send, to a repeat of it, and to `session.send_status` before and after a restart.
- `04-head-before.json`: `session.head` names the message under `waiting_send`.
- `06-due-before-drain.json`: the limit's reset has come and nothing has started yet. The wait
  goes on without `next_ms`.
- `07-finished.json`, `09-finished-reopened.json`: delivered once, as a turn of its own.
- `08-head-after.json`: the head after that turn.
