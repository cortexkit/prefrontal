# A Fonso that isn't confirmed on this computer

After a restore, or after another computer took this one's place, a Fonso takes no
messages before it's certain that it works here. These are the whole requests and
replies of `fleet.status` and `agent.details`, taken from the real handlers in this
order.

| Samples | When |
| --- | --- |
| `fleet-computer-replaced`, `details-computer-replaced` | Another computer took this one's place. |
| `fleet-residence-pending`, `details-residence-pending` | This computer is used again, and the Fonso's place isn't confirmed yet. |
| `fleet-works-again`, `details-works-again` | The place is confirmed. |
| `fleet-chat-missing`, `details-chat-missing` | The Fonso was reported as deleted by mistake and came back, but this computer has no chat of it: no residence, no session, and `releasedHere` still tells of the deletion. |
| `fleet-first-start-failed`, `details-first-start-failed` | For comparison: a new Fonso whose first start failed for good. |

`status` has the form that a chat that couldn't start has, too:

- `state` is `waiting` when CortexKit goes on by itself. It is `failed`, with
  `retrying: false`, when nothing comes by itself.
- `code` is the reason, and `text` a finished sentence for the person.
- `causes` holds one cause, `fonso_admission_wait`, with the same reason in
  `values.reason`.
- `status` is gone as soon as the Fonso takes messages. `fleet.status_watch` reports
  each change, and the end as `null`.

| `code` | `state` |
| --- | --- |
| `computer_replaced` | `failed` |
| `residence_pending` | `waiting` |
| `replacement_summary_pending` | `waiting` |
| `folder_not_approved` | `waiting` |
| `restored_chat_pending` | `waiting` |
| `restored_chat_missing` | `failed` |

Show `text` for a code you don't know. A present `status` comes before a missing residence or
session and before `releasedHere`: it's computed for every read, the others tell of the past.

A first start that failed uses the same form, and `folder_not_approved` exists in both.
Tell them apart by the cause: `hire_…` belongs to a failed first start, and
`fonso_admission_wait` to the reasons above. Only the former can be solved by hiring the
Fonso again.

Record the samples again:

```sh
UPDATE_NOT_CONFIRMED_HERE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --features prefrontal-core-module/fault-seams,prefrontal-core-module/test-support --bins -E 'test(a_fonso_that_is_not_confirmed_here)'
```

Then renew the checksum here with `shasum -a 256 samples.json > SHA256SUMS`.
