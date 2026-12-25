# A turn stops because its model list was withdrawn (broca-catalog-withdrawn-v1, pre-tag 2)

Model Runner will check before every request to a provider whether its model list is still trusted
(Model Catalog's signed record). If it isn't, it sends nothing. Built, and still switched off: the
version that switches it on comes after 0.4.288. Synthetic data, written by the real session actor
and runner in tests of `wip/0288-all`.

`provider_code: "catalog_withdrawn"`, always `class: "transient"`. `cause` says why, and is missing
when the list simply was withdrawn:

- (none): Model Catalog withdrew the list.
- `model_list_replaced`: another list took its place while the turn ran, or before a waiting
  message had its turn.
- `model_list_refresh_failed`: a new list is there, but couldn't be read yet.
- `trust_record_unreadable`: the record couldn't be read or checked.

Files:

- `started-*.json`: a turn that had already sent a request. `last_run_error` and `last_run_state` as
  `session.head` gives them, `result` (`run.result`), `status` (`run.status`), `units` (the live
  feed). What was used so far stays counted.
- `queued-refresh-failed.json`, `pending-frozen-due.json`: a waiting message whose turn came. The run
  ends without a request; `send` is what `session.send_status` answers (`not_delivered`).
- `withdrawn-new-send.json`: a new message is refused; nothing is stored.
- `pending-new-send.json`: the check isn't ready, or the new list isn't loaded; try again.
- `*-fork-ask.json`: a side question is refused.
- `system-one-*.json`: classification (16) and completion (20) with one answer already there. Its
  other items fail with `provider_error`.
