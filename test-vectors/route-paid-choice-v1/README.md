# Routing refusal with an undecided pay-per-use key

`refused-job.json` is the error object that AI Model Routing (`cortexkit/striatum`) answers when a
pay-per-use key could do the job, but the person hasn't decided yet whether it may be used without
naming a model. It is `/refused-job/reply` of Striatum's
`test-vectors/route-settings-page-v1/paid-choice.json`, recorded from its real handler with an
invented plan and invented models.

`detail.paid_choice.plans` names the keys. Their models also stand under `blockingCauses` as
`excluded_by_operator`; the texts for people and models leave those out and name the key instead.
The test is in `crates/prefrontal-runners/src/routing_refusal_summary.rs`.
