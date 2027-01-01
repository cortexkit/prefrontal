# A message that ended without an answer because of its cost

Written by Model Runner's own code for version 0.4.306; stand-ins for the model and the Spending Tracker, synthetic names. Each case has up to three answers: `session.head` (`.head`), `run.status` and `run.result`. `.open` is the
answer while the chat is open, `.reopened` the one after it was closed and opened again. They are equal in all cases here.

| Case | What happened | `nothing_ran` | `reason` of the limit |
|---|---|---|---|
| `declined-before-the-first-request` | The person said no to the card at the start. | `true` | `declined` |
| `declined-after-a-step` | One step was answered and paid; the no came for a later one. | left out | `declined` |
| `declined-after-a-full-account` | The request met a full account, and the person said no to going on for money. | left out | `declined` |
| `ended-at-the-limit-before-the-first-request` | The message was sent with `on_spend_limit: "refuse"`, and the limit was full at its start. No card. | `true` | `limit_reached` |
| `ended-at-the-limit-after-a-step` | The same, but the limit was full at a later step. | left out | `limit_reached` |
| `ended-at-the-limit-while-waiting` | The same for a message that still waited for its turn. Only `run.result`: the chat's last turn is another one. | `true` | `limit_reached` |
| `refused-by-a-hook` | For comparison: no spending at all, a hook refused the message. | `true` | – |

Where to look:

* `nothing_ran: true` on the error (`error` in `run.status` and `run.result`, `last_run_error` in `session.head`) means that no request of this message left the computer. Missing means "not known", never "something ran".
* The limit itself: `error.detail` in `run.status` and `run.result`, `last_run_error.spend_limit` in `session.head`. The same object in all three.
* All of them have `provider_code: "spend_limit_reached"` and `class: "permanent"`. Whether the person said no is in `limit.reason` only.
* `reason` is the budget contract's: `limit_reached`, `totals_unsynced` or `declined`, and a missing one means `limit_reached`. (Until 02:27Z on 1 January the three cases of a full limit said `scope_limit` here. That was
  a made-up word of my stand-in for the Spending Tracker, which Model Runner passes on unchanged; no real Spending Tracker sends it. I replaced the word in the files; everything else is as recorded.)
