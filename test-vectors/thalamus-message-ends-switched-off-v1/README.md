# thalamus-message-ends-switched-off-v1

A person switches the program of a chat off while a message waits in it. After five minutes the
message ends. Recorded from the runner of `73a0f1cc3f` on a stand-in host; ids and times are made up.

| File | What it is |
|---|---|
| `waited.session.send_status.reply.json` | `session.send_status` of the message: `not_delivered`, `reason: "host_unavailable"`, with its `run_id`. |
| `waited.run.status.reply.json` | `run.status` of that run: `error.cause` and `error.detail.cause` are `switched_off`, `error.detail.subject.harness` names the program, and `error.message` is the sentence for the person. `run.result` has the same `error`. |

It isn't sent by itself when the program is switched on again.
