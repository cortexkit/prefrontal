# Whether the Fonso of a chat sleeps

`agent.sleep {runner, harness, session}` answers whether the person has put the
Fonso of this chat to sleep, and since when. Only the module that serves the
person's chats to the apps may ask, on its own route. It asks before it repeats a
message that it kept while a runner was down.

- Only the person's Sleep counts: not do-not-disturb, not a move or a restart, not
  an account that has no room.
- A chat that the Fonso has left counts as well, because a message kept for it
  goes to the Fonso's present chat.
- A chat without a Fonso, a quick session and an unknown chat are not asleep.
- `store_unavailable` can be tried again.

The files are the real operation's output, checked by
`the_samples_are_the_operations_answers`. The names in them belong to nobody.
Verify them with `sha256sum -c SHA256SUMS`, and record them anew with:

```sh
UPDATE_AGENT_SLEEP_VECTORS=1 cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --bins -E 'test(agent_sleep)'
```
