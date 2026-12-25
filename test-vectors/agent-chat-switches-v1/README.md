# A Fonso's changes of harness

`agent.chat_switches {agent_id}` answers which chats of a Fonso followed one
another when its harness changed. Only the module that serves the person's chats
to the apps may ask; it brings undelivered messages along to the new chat.

- `switches` is ordered, the newest change last. A Fonso that never changed its
  harness, or that Agent Coordination doesn't know, has an empty list.
- `from` and `to` name a chat by the module that runs it (`runner`), its
  `harness` and that runner's own name for it (`session`). A Fonso that goes back
  to a harness gets a new chat there.
- `committed_at_ms` is the moment since which the Fonso lives in `to`. A change
  is in the list from then on, so before Agents and Projects names the new chat.
  One that was called off is never in it.
- Every refusal has a `code`; `store_unavailable` can be tried again.

The files are the real operation's output, checked by
`the_samples_are_the_operations_answers`. The names in them belong to nobody.
Verify them with `sha256sum -c SHA256SUMS`, and record them anew with:

```sh
UPDATE_CHAT_SWITCH_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(chat_switches)'
```
