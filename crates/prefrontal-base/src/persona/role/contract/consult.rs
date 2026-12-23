//! Contract derivation for consult/athena roles (`athena.panel_member`, `athena.synthesizer`).

use prefrontal_core::consult::types::{
    ClaimStance, EvidenceRequestType, RequestPriority, VerdictStatus,
};

/// Derive the output contract for `athena.panel_member` from `MemberVerdict` decoder types.
pub fn derive_athena_panel_member_contract() -> String {
    let verdict_statuses = [
        VerdictStatus::Final,
        VerdictStatus::ForcedFinal,
        VerdictStatus::NeedMoreContext,
        VerdictStatus::Abstain,
    ]
    .iter()
    .map(|s| {
        serde_json::to_string(s)
            .unwrap()
            .trim_matches('"')
            .to_string()
    })
    .collect::<Vec<_>>()
    .join(" | ");

    let claim_stances = [
        ClaimStance::Support,
        ClaimStance::Refine,
        ClaimStance::Reject,
        ClaimStance::Uncertain,
    ]
    .iter()
    .map(|s| {
        serde_json::to_string(s)
            .unwrap()
            .trim_matches('"')
            .to_string()
    })
    .collect::<Vec<_>>()
    .join(" | ");

    let request_types = [
        EvidenceRequestType::Read,
        EvidenceRequestType::ExpandAround,
        EvidenceRequestType::FollowSymbol,
        EvidenceRequestType::Zoom,
        EvidenceRequestType::Outline,
        EvidenceRequestType::Callgraph,
        EvidenceRequestType::Git,
        EvidenceRequestType::Search,
    ]
    .iter()
    .map(|request_type| {
        serde_json::to_string(request_type)
            .unwrap()
            .trim_matches('"')
            .to_string()
    })
    .collect::<Vec<_>>()
    .join(" | ");

    let request_priorities = [
        RequestPriority::Curiosity,
        RequestPriority::Useful,
        RequestPriority::Blocking,
    ]
    .iter()
    .map(|priority| {
        serde_json::to_string(priority)
            .unwrap()
            .trim_matches('"')
            .to_string()
    })
    .collect::<Vec<_>>()
    .join(" | ");

    format!(
        r#"```json
{{
  "member_id": "<your member id>",
  "round": <round_number>,
  "verdict_status": "{verdict_statuses}",
  "based_on": "P<round>",
  "basis_watermark": <int>,
  "claims": [
    {{
      "id": "<claim_id>",
      "statement": "<claim text>",
      "stance": "{claim_stances}",
      "target_claim_id": null,
      "confidence": <float 0.0..1.0>,
      "evidence_refs": ["<evidence_unit_id>"],
      "contra_evidence_refs": []
    }}
  ],
  "residual_gaps": [],
  "narrative": "<the reasons for the verdict>",
  "requests": [
    {{
      "type": "{request_types}",
      "address": {{ }},
      "target": "",
      "scope": null,
      "priority": "{request_priorities}",
      "expected_discriminant": "<decision the evidence would resolve, or null>",
      "max_tokens": null
    }}
  ]
}}
```

Rules:
- Every object carries every key shown above, even when its value is null, "" or []. The submit tool refuses a reply that leaves a key out.
- verdict_status must be one of: {verdict_statuses}.
- claims[].stance must be one of: {claim_stances}.
- requests must be [] unless verdict_status is need_more_context.
- requests[].type must be one of: {request_types}.
- requests[].priority must be one of: {request_priorities}.
- Each request carries all seven keys: type, address, target, scope, priority, expected_discriminant and max_tokens. With an address, target is "" and scope is null. expected_discriminant is null when you name no decision. max_tokens is null unless you cap the returned evidence at that many tokens."#
    )
}

/// Derive the output contract for `athena.synthesizer` from synthesis decoder expectations.
pub fn derive_athena_synthesizer_contract() -> String {
    r#"OUTPUT CONTRACT (Athena Synthesis)
Reply with exactly one JSON object and no other text:

```json
{
  "narrative": "<synthesis summary and assessment>",
  "recommendation": ["<claim_id_1>", "<claim_id_2>"]
}
```

Rules:
- recommendation must be an array containing only namespaced claim IDs from the structured member verdicts.
- The prompt may provide compact aliases such as `m0.claim-1`; the module expands them to namespaced claim IDs before rendering their stored statements.
- narrative must be non-empty."#
        .to_string()
}
