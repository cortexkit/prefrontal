//! Contract derivation for specification roles (`spec.gather`, `spec.member`, `spec.aggregator`).

use prefrontal_core::campaign::spec::{
    SpecFindingCategory, SPEC_AGGREGATOR_REPLY_SCHEMA_V1, SPEC_FINDING_CATEGORIES,
    SPEC_MEMBER_REPLY_SCHEMA_V1,
};
#[cfg(test)]
use prefrontal_core::evidence::types::OMISSION_WHY_VARIANTS;

/// Derive the output contract for `spec.gather` from the shared gather reply decoder.
pub fn derive_spec_gather_contract() -> String {
    crate::gather::reply::derive_gather_reply_contract("Spec Gather Reply")
}

/// Derive the output contract for `spec.member` from `SpecMemberReply` decoder types.
pub fn derive_spec_member_contract() -> String {
    derive_spec_member_contract_from(SPEC_FINDING_CATEGORIES)
}

/// Derive the spec member contract as offered to a seat with the given submit-tool mode.
pub fn derive_spec_member_contract_with_submit_tool(submit_tool: bool) -> String {
    let mut rendered = derive_spec_member_contract();
    rendered.push_str(spec_member_recording_instruction(submit_tool));
    rendered
}

/// The per-seat suffix, kept out of the system prefix shared by all campaign members.
pub fn spec_member_recording_instruction(submit_tool: bool) -> &'static str {
    if submit_tool {
        "\n\nReview one point at a time. When you have checked a finding against the draft and the code, call record_finding for it and end that response; start the next point in a new response. Don't hold checked findings back to file them together: a call is saved only when the response that holds it finishes, so a long response cut off at the output limit loses every finding still in it. To change a finding, record its id again; to drop it, record its id with withdrawn: true and a reason. Recorded findings join your review without being repeated, so submit_result needs only what you haven't recorded and any finding you want to restate; a finding there replaces a recorded one with the same id. Make your last record_finding call in an earlier response than submit_result: submit_result ends your turn, so a recording sent beside it may not be saved."
    } else {
        ""
    }
}

fn derive_spec_member_contract_from(category_source: &[SpecFindingCategory]) -> String {
    let category_definitions = category_source
        .iter()
        .map(|category| format!("{}: {}.", category.token(), category.definition()))
        .collect::<Vec<_>>()
        .join("\n");

    format!(
        r#"Finish with exactly one submit_result call whose input is one JSON object with schema {schema}; if no submit_result tool is offered, reply with exactly that JSON object and nothing else:

```json
{{
  "schema": "{schema}",
  "findings": [
    {{
      "id": null,
      "category": "<one category below>",
      "section": "<canonical section id>",
      "blocking": <bool>,
      "detail": "<testable detail>",
      "question": null,
      "where": null
    }}
  ],
  "proposed_sections": [],
  "summary": "<one paragraph>"
}}
```

Every finding carries all seven keys shown, even when the value is null; the submit tool refuses a finding that leaves one out. id is your own short label for the finding (for example F1), or null.
A {needs_evidence} finding sets question (the repository fact to check) and where (paths or symbols to read first). It is never blocking. Every other finding sets question and where to null.
Out of scope: verdicts, verdict_status, patches, unified diffs, and prose outside the JSON. proposed_sections is a list of {{"section": <section name>, "body": <complete replacement Markdown body>}} entries, not patches; [] when you propose none.
{category_definitions}"#,
        schema = SPEC_MEMBER_REPLY_SCHEMA_V1,
        needs_evidence = SpecFindingCategory::NeedsEvidence.token(),
    )
}

/// Derive the output contract for `spec.aggregator` from `SpecAggregatorReply` decoder types
/// and the `emit_section` tool declaration.
pub fn derive_spec_aggregator_contract() -> String {
    derive_spec_aggregator_contract_from(SPEC_FINDING_CATEGORIES)
}

fn derive_spec_aggregator_contract_from(category_source: &[SpecFindingCategory]) -> String {
    let emit_tool = emit_section_tool_declaration();
    let tool_name = emit_tool["name"].as_str().unwrap_or("emit_section");
    let tool_desc = emit_tool["description"].as_str().unwrap_or("");
    let tool_required = emit_tool["input_schema"]["required"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(serde_json::Value::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();

    let category_tokens = category_source
        .iter()
        .map(|c| c.token())
        .collect::<Vec<_>>()
        .join(" | ");

    format!(
        r#"OUTPUT CONTRACT (Spec Aggregator Reply)
Complete section bodies MUST be emitted via the `{tool_name}` tool:
- Tool: `{tool_name}` ({tool_desc})
- Parameters required: {tool_required}

Final reply MUST be a single JSON object with schema `{schema}`. Include every member below. Use [] for inapplicable lists, never null or the string "null". Only convergence_assessment and slice_plan may be null in an ordinary merge. A chair_supply id correction uses the top-level chair_supply list, [] for every other list, and null for schema, summary, convergence_assessment and slice_plan:

```json
{{
  "schema": "{schema}",
  "findings": [
    {{
      "id": null,
      "category": "{category_tokens}",
      "detail": "<explanation>",
      "blocking": <bool>,
      "section": "<section_name>",
      "question": null,
      "where": null
    }}
  ],
  "revised_sections": ["<section_name>"],
  "unrevised_sections": [{{
    "section": "<section_name>", "reason": "<reason for retaining unchanged>"
  }}],
  "ruling_dispositions": [{{
    "ruling": "<ruling_id>", "disposition": "applied: <sections and explanation>"
  }}],
  "convergence_assessment": {{
    "trajectory": [<blocking_cluster_count>], "novelty_rate": <number>,
    "chair_supply": [], "verdict": "CONTINUE | FOLD_AND_MINT | ESCALATE",
    "continue_rounds": null, "read": "<one non-empty paragraph>"
  }},
  "slice_plan": null,
  "summary": "<fold summary>",
  "chair_supply": []
}}
```

A `{needs_evidence}` finding also carries `question` (the repository fact to check) and `where` (paths or symbols to read first). It is never blocking."#,
        tool_name = tool_name,
        tool_desc = tool_desc,
        tool_required = tool_required,
        schema = SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
        category_tokens = category_tokens,
        needs_evidence = SpecFindingCategory::NeedsEvidence.token(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persona::role::cache_identity::{
        aggregator_campaign_cache_key, gather_campaign_cache_key, RenderCacheKey,
    };
    use crate::persona::role::contract::DerivedContract;

    #[test]
    fn decoder_category_growth_invalidates_member_and_aggregator_contract_identities() {
        let mut categories = SPEC_FINDING_CATEGORIES.to_vec();
        categories.push(SpecFindingCategory::DownstreamUsability);

        let member_before = derive_spec_member_contract();
        let member_after = derive_spec_member_contract_from(&categories);
        let aggregator_before = derive_spec_aggregator_contract();
        let aggregator_after = derive_spec_aggregator_contract_from(&categories);
        assert_ne!(member_before, member_after);
        assert_ne!(aggregator_before, aggregator_after);

        let member_before = DerivedContract::new("spec.member", member_before);
        let member_after = DerivedContract::new("spec.member", member_after);
        assert_ne!(member_before.contract_hash, member_after.contract_hash);
        assert_ne!(
            RenderCacheKey::new("source", "context", &member_before.contract_hash),
            RenderCacheKey::new("source", "context", &member_after.contract_hash)
        );

        let aggregator_before = DerivedContract::new("spec.aggregator", aggregator_before);
        let aggregator_after = DerivedContract::new("spec.aggregator", aggregator_after);
        assert_ne!(
            aggregator_before.contract_hash,
            aggregator_after.contract_hash
        );
        assert_ne!(
            aggregator_campaign_cache_key(&aggregator_before.contract_hash),
            aggregator_campaign_cache_key(&aggregator_after.contract_hash)
        );
    }

    #[test]
    fn gather_contract_contains_decoder_fields_and_closed_omission_vocabulary() {
        let contract = DerivedContract::new("spec.gather", derive_spec_gather_contract());
        for field in [
            "interpretation",
            "snippets",
            "omissions",
            "answers",
            "unanswered",
            "questionId",
            "startLine",
            "endLine",
        ] {
            assert!(contract.rendered.contains(field), "missing field {field}");
        }
        for why in OMISSION_WHY_VARIANTS {
            assert!(contract.rendered.contains(why.as_str()));
        }
        assert!(
            gather_campaign_cache_key(&contract.contract_hash).contains(&contract.contract_hash)
        );
    }
}

/// The per-send tool declaration is kept beside the accumulator so the model's
/// input contract and its ingress validation cannot drift apart.
pub fn emit_section_tool_declaration() -> serde_json::Value {
    serde_json::json!({
        "name": "emit_section",
        "description": "Emit one complete replacement body for a skeleton-selected spec section. Call once per section; the final reply must contain metadata only.",
        "input_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["section_name", "body"],
            "properties": {
                "section_name": {
                    "type": "string",
                    "description": "Exact section name selected by the skeleton."
                },
                "body": {
                    "type": "string",
                    "minLength": 1,
                    "description": "The complete replacement body, including all markdown required for this section."
                }
            }
        },
        "module": prefrontal_core::MODULE_ID
    })
}
