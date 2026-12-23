# Flow decision cards v2

History: v2 replaces v1 (preserved by the `flow-decision-card-v1` git tag) with required, typed details identifying the uncertain run and call, or the limit that disabled a flow. The body is internally tagged by `decision`; unknown keys and reason codes are refused.

Basal executes flows and asks the human operator to settle uncertain call outcomes or re-enable disabled flows. These cards identify the flow rather than naming an agent or chat session as their subject.
`reconcile` pins four choices; `reenable` and `grant_lost` pin two. Each request has exactly one
`decline` choice, named by `default`; all other choices use `choose`.
The flow body is display data, not authorization. Core does not execute a choice,
so even an answered card has no `execution` field. Expiry returns the decline
choice for `reconcile` and `reenable` in the answer log without notifying an agent.
`grant_lost` settles as `expired` with no `answered_choice_id`: neither choice is
applied on silence, and Basal keeps polling for the existing operator-created grant.

`grant_lost` carries `flow_id`, `provider` (module ID), `grant` (opaque string,
at most 4096 bytes), `grant_label` (untrusted provider display text), and
`refused_at_ms`. Core never decodes or normalizes the grant token. Its choices are
`check_now` (`choose`), which asks Basal to re-check the existing grant, and
`keep_disabled` (`decline`, the required safe default), which tells Basal to stop
polling until the operator or agent enables the flow. The safe default is not an
implicit answer. Only an explicit operator answer applies either choice.

Core derives a pending-card key by SHA-256 hashing the JSON string tuple
`[flow_id, provider, grant]`. Token identity is byte-for-byte, including whitespace.
A repeated loss updates the same pending card's label and refusal time, even if
the reporting session or caller's dedup key changes. A settled card does not
suppress a later loss.

Each `*-request.json` is the raw requester body. Each `*-phone.json` is the live
pending phone projection with only the generated ID and timestamps normalized
(ID `el_vector`, creation time 1000 ms and expiry time 61000 ms). Nested flow body keys remain snake_case.

Regenerate from the repository root:

```sh
UPDATE_FLOW_DECISION_V2_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(elicitation_flow_decision_basal_answers_and_phone_vectors)'
```

Without `UPDATE_FLOW_DECISION_V2_VECTORS`,
`elicitation_flow_decision_basal_answers_and_phone_vectors` compares the pinned bytes
against live request dispatch and phone serialization.

The phone/Swift-facing outer key is `flowDecision`; its nested keys stay
snake_case and this variant has no `version`. The requester answer feed uses
`flow_decision` and returns the token unchanged. For `grant_lost`, expiry omits `answered_choice_id`
(and `answeredChoiceId` on the phone), rather than returning `keep_disabled`.
