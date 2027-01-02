# `chat.deliver` with a sender's role

Replies from Agent Coordination's real handler to messages whose sender has a role. Chat Bots
may send this form when Agent Coordination lists `chat-sender-role/v1` in `provides`.

- `sender` is `{role, ref, name?, handle?}`. `role` is `owner` (the person this computer belongs
  to) or `allowed` (somebody they let ask). `ref` is an opaque id of 1 to 256 printable ASCII
  characters. `account_id` can't stand beside them.
- `text` holds only the sender's own words. `quoted` holds up to 20 passages that they quoted or
  forwarded, each `{text, from?}`. Together they have at most 64 KiB, and one of them has text.
- `room` and `message` are required in this form.
- A Fonso that lives on another computer is refused with `agent_elsewhere`, and
  `detail` is `{computer, agent_name}`: that computer's and the Fonso's name, either may be `null`.

`text` beside a result is the notice that the Fonso reads. An owner's message is a request, like
a message in the app, but never an approval, and a Fonso can't cite it as the person's words.
The generated ids are replaced by fixed made-up ones.

`chat-revoke.json` holds the replies of `chat.revoke {ref}`, which Agent Coordination lists as
`chat-revoke/v1`. It takes back what this sender wrote and no Fonso has started on. `dropped`
counts messages that no Fonso will get. `recalling` counts messages that already wait in a
Fonso's chat program: they are taken back within seconds, unless the Fonso starts on them first.
Repeating the call is harmless, and `recalling` is 0 once nothing waits there. While a Fonso with
such a message moves to another computer, the answer is `unavailable`, and the call is repeated.

Regenerate the files from the repository root:

```sh
CHAT_DELIVER_UPDATE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --features prefrontal-core-module/fault-seams,prefrontal-core-module/test-support --bins -E 'test(a_sender_with_a_role) | test(revoking_a_sender)'
(cd test-vectors/chat-deliver-role-v1 && shasum -a 256 README.md chat-deliver.json chat-revoke.json > SHA256SUMS)
```
