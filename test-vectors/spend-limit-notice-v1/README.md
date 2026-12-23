# Spend limit notices

`spend-limit-notice.json` captures what a head and the person receive after
Prefrontal reads the Spending Tracker's `budget-owner-v1` events reply in
response to a subscribe frame. The upstream frame bodies are copied unchanged
into `crates/prefrontal-core-module/fixtures/spend-limit-notice-v1/`.

| Sample | Captured output |
| --- | --- |
| `head-pending` | The inbox renderer's text for the local head named by the pending event. |
| `app-refused` | The `notice.list` reply with the system attention notice for the refused event, which names no head. |
| `phone-push-refused` | The plaintext built for the refused event by the production attention scheduler and push payload builder. |

The pending event does not create a person notice; its card is delivered separately.
The capture uses a test store and a fixed clock. It does not send to a live device.

The `spend_limit_notice_real_handler_samples` test compares these records with
the live handlers. To regenerate, set `SPEND_LIMIT_NOTICE_SAMPLE_OUT` to an
absolute output path when running that filtered test.
