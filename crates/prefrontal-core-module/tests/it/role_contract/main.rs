use prefrontal_core::evidence::types::OmissionWhy;
use prefrontal_core_module::persona::context::v2::PERSONA_CONTEXT_V2;
use prefrontal_core_module::persona::context::{
    ContextTargetKind, PersonaContext, PERSONA_CONTEXT_V1,
};
use prefrontal_core_module::persona::revision::RenderCache;
use prefrontal_core_module::persona::role::cache_identity::{
    aggregator_campaign_cache_key, current_aggregator_campaign_cache_key,
    current_gather_campaign_cache_key, gather_campaign_cache_key,
};
use prefrontal_core_module::persona::role::contract::{
    contract_hash, derive_contract, is_derived_role, is_frozen_prose_role,
    verify_verbatim_contiguous_delivery, VerbatimDeliveryError, ALL_DERIVED_ROLES,
    ALL_FROZEN_PROSE_ROLES,
};
use prefrontal_core_module::persona::role::embedded_base::with_test_embedded_role;
use prefrontal_core_module::persona::role::is_valid_role_id;
use prefrontal_core_module::persona::role::waiver::entries;
use prefrontal_core_module::persona::role::waiver::shrink_only::{
    refuse_loadability_waiver, validate_creation_baseline, validate_shrink_only,
    WaiverValidationError,
};
use prefrontal_core_module::persona::role::waiver::{
    find_contract_frozen_waiver, is_contract_frozen, RoleWaiverEntry, ToolLiteralWaiver,
};
use prefrontal_core_module::persona::template::codes;
use prefrontal_core_module::persona::template::contract_context::is_contract_reference_allowed;
use prefrontal_core_module::persona::template::TemplateBundle;
use prefrontal_core_module::persona::wire::{AuthenticatedActor, PersonaKind};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use serde_json::{json, Value};

fn sample_role_context(role_id: &str) -> Value {
    json!({
        "agent": {
            "name": null,
            "agent_id": null,
            "project": "proj-test",
            "workspace": "ws-test",
            "role": role_id,
        },
        "model": {
            "provider": "anthropic",
            "id": "claude-sonnet",
            "family": "claude",
            "variant": "standard",
        },
        "harness": {
            "id": "opencode",
            "capabilities": {
                "steer_native": true,
                "enqueue_native": true,
            },
        },
        "tools": {
            "read": true,
            "write": true,
        },
        "mcp": {},
        "demand": {
            "iq": 80,
            "eq": 80,
        },
        "config": {
            "tools": { "mode": "work" },
            "board": { "enabled": true },
            "athena": { "enabled": true },
            "status_line": { "gh": true },
            "substrates": {
                "default": "local",
                "workloads": {},
            },
        },
        "env": {
            "os": "darwin",
            "timezone": "America/New_York",
            "locale": "en-US",
        },
    })
}

// ─────────────────────────────────────────────────────────────────────────────
// Contract derivation from decoder types & constants
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn derived_roles_render_from_decoder_types_and_constants() {
    for role_id in ALL_DERIVED_ROLES {
        let derived = derive_contract(role_id)
            .unwrap_or_else(|| panic!("role `{role_id}` failed contract derivation"));
        assert!(
            !derived.rendered.is_empty(),
            "role `{role_id}` derived contract must not be empty"
        );
        assert!(
            !derived.contract_hash.is_empty(),
            "role `{role_id}` contract hash must not be empty"
        );
        assert_eq!(
            derived.contract_hash,
            contract_hash(role_id),
            "contract_hash helper must agree with derived contract hash"
        );
    }

    // spec.gather derives from OmissionWhy:
    let gather_contract = derive_contract("spec.gather").unwrap();
    for why in [
        OmissionWhy::Budget,
        OmissionWhy::EmptyResult,
        OmissionWhy::SkippedCandidate,
        OmissionWhy::DepthLimit,
    ] {
        assert!(
            gather_contract.rendered.contains(why.as_str()),
            "spec.gather contract must derive from OmissionWhy variant `{}`",
            why.as_str()
        );
    }

    // spec.member derives from SpecFindingCategory and SPEC_MEMBER_REPLY_SCHEMA_V1:
    let member_contract = derive_contract("spec.member").unwrap();
    assert!(member_contract.rendered.contains("spec-member-reply-v1"));
    assert!(member_contract.rendered.contains("substance_theater"));
    assert!(member_contract.rendered.contains("downstream_usability"));

    // spec.aggregator derives from emit_section tool declaration:
    let agg_contract = derive_contract("spec.aggregator").unwrap();
    assert!(agg_contract.rendered.contains("emit_section"));
    assert!(agg_contract.rendered.contains("section_name"));
    assert!(agg_contract.rendered.contains("spec-aggregator-reply-v1"));
}

#[test]
fn unified_gather_contract_uses_the_model_reply_decoder_shape() {
    let role_id = "sidekick.gather";
    assert!(is_valid_role_id(role_id));
    assert!(is_derived_role(role_id));
    let rendered = derive_contract(role_id).expect("gather contract").rendered;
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
        assert!(
            rendered.contains(field),
            "gather contract omits decoder field `{field}`"
        );
    }
    assert!(!rendered.contains("FoldedPackage"));
    assert!(!rendered.contains("rootOrdinal"));
}

// ─────────────────────────────────────────────────────────────────────────────
// Persona-context/v2, context extension, validate_references
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn inbound_context_supplying_own_contract_key_is_rejected() {
    let mut raw = sample_role_context("spec.gather");
    raw["contract"] = json!("inbound attacker contract");

    let parsed = PersonaContext::parse(&raw, ContextTargetKind::Role);
    assert!(
        parsed.is_err(),
        "inbound context supplying its own `contract` key must be rejected"
    );
    let err = parsed.unwrap_err();
    assert!(
        err.message.contains("contract"),
        "error message must mention contract rejection"
    );
}

#[test]
fn validate_references_admits_contract_only_for_derived_role_on_v2() {
    // 1. Derived role on v2 -> admitted (unless waived):
    // For an unwaivered derived role, e.g. "spec.member":
    assert!(is_contract_reference_allowed(
        Some("spec.member"),
        Some(PersonaKind::Role),
        PERSONA_CONTEXT_V2
    ));

    // 2. Frozen-prose role (mason, explore) -> rejected:
    assert!(!is_contract_reference_allowed(
        Some("mason"),
        Some(PersonaKind::Role),
        PERSONA_CONTEXT_V2
    ));
    assert!(!is_contract_reference_allowed(
        Some("explore"),
        Some(PersonaKind::Role),
        PERSONA_CONTEXT_V2
    ));

    // 3. Agent persona -> rejected:
    assert!(!is_contract_reference_allowed(
        Some("alfonso"),
        Some(PersonaKind::Agent),
        PERSONA_CONTEXT_V2
    ));
    assert!(!is_contract_reference_allowed(
        Some("alfonso"),
        None,
        PERSONA_CONTEXT_V2
    ));

    // 4. Any role on persona-context/v1 -> rejected:
    assert!(!is_contract_reference_allowed(
        Some("spec.member"),
        Some(PersonaKind::Role),
        PERSONA_CONTEXT_V1
    ));

    // 5. Template validation passes for derived role on v2:
    let mut bundle = TemplateBundle::new("entry.md");
    bundle.add_source("entry.md", "Prefix\n{{ contract }}\nSuffix");
    bundle.set_target("spec.member", PersonaKind::Role, PERSONA_CONTEXT_V2);
    assert!(
        bundle.validate().is_ok(),
        "template referencing `contract` on v2 for derived role must pass"
    );

    // 6. Template validation fails for same template on v1:
    let mut bundle_v1 = TemplateBundle::new("entry.md");
    bundle_v1.add_source("entry.md", "Prefix\n{{ contract }}\nSuffix");
    bundle_v1.set_target("spec.member", PersonaKind::Role, PERSONA_CONTEXT_V1);
    let v1_result = bundle_v1.validate();
    assert!(
        v1_result.is_err(),
        "template referencing `contract` on v1 must fail validation"
    );
    assert_eq!(v1_result.unwrap_err().code, codes::UNKNOWN_REFERENCE);

    // 7. Template validation fails for agent persona referencing contract:
    let mut bundle_agent = TemplateBundle::new("entry.md");
    bundle_agent.add_source("entry.md", "Prefix\n{{ contract }}\nSuffix");
    bundle_agent.set_target("alfonso", PersonaKind::Agent, PERSONA_CONTEXT_V2);
    assert_eq!(
        bundle_agent.validate().unwrap_err().code,
        codes::UNKNOWN_REFERENCE
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Contract hash participation in cache keys & render cache mutation
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn contract_hash_participates_in_campaign_cache_keys() {
    let hash_v1 = "1111111111111111111111111111111111111111111111111111111111111111";
    let hash_v2 = "2222222222222222222222222222222222222222222222222222222222222222";

    let gather_key1 = gather_campaign_cache_key(hash_v1);
    let gather_key2 = gather_campaign_cache_key(hash_v2);
    assert_ne!(gather_key1, gather_key2);
    assert!(gather_key1.contains(hash_v1));
    assert!(gather_key2.contains(hash_v2));

    let agg_key1 = aggregator_campaign_cache_key(hash_v1);
    let agg_key2 = aggregator_campaign_cache_key(hash_v2);
    assert_ne!(agg_key1, agg_key2);
    assert!(agg_key1.contains(hash_v1));
    assert!(agg_key2.contains(hash_v2));

    // Live campaign cache keys work and are non-empty:
    let live_gather = current_gather_campaign_cache_key();
    let live_agg = current_aggregator_campaign_cache_key();
    assert!(!live_gather.is_empty());
    assert!(!live_agg.is_empty());
}

#[test]
fn mutation_drop_contract_hash_from_render_cache_key_serves_stale_entry() {
    let cache = RenderCache::default();
    let source_rev = "src_rev_abc";
    let context_hash = "ctx_hash_def";
    let contract_hash_1 = "contract_hash_state_1";
    let contract_hash_2 = "contract_hash_state_2";

    // Call 1 with decoder state 1:
    let res1 = cache
        .get_or_render_with_contract(source_rev, context_hash, contract_hash_1, || {
            Ok("rendered output state 1".to_string())
        })
        .unwrap();
    assert_eq!(res1.bytes_utf8, "rendered output state 1");

    // Call 2 with decoder state 2 (contract_hash moves from 1 to 2, template and context unchanged):
    let res2 = cache
        .get_or_render_with_contract(source_rev, context_hash, contract_hash_2, || {
            Ok("rendered output state 2".to_string())
        })
        .unwrap();
    // With contract hash participating in the render cache key:
    assert_eq!(
        res2.bytes_utf8, "rendered output state 2",
        "changing decoder enum must not serve stale cached output"
    );
    assert_ne!(res1.material_hash, res2.material_hash);

    // MUTATION PROOF: If contract hash were dropped from the key (both using ""):
    let stale_cache = RenderCache::default();
    let _ = stale_cache
        .get_or_render(source_rev, context_hash, || Ok("stale state 1".to_string()))
        .unwrap();
    let stale_turn_2 = stale_cache
        .get_or_render(source_rev, context_hash, || {
            Ok("would-be state 2".to_string())
        })
        .unwrap();
    assert_eq!(
        stale_turn_2.bytes_utf8, "stale state 1",
        "dropping contract hash from key serves stale entry (verifying mutation sensitivity)"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Derivation and live hash for all derived roles at once
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn all_derived_roles_hold_live_derived_hashes() {
    for role_id in ALL_DERIVED_ROLES {
        assert!(is_derived_role(role_id));
        let hash = contract_hash(role_id);
        assert_eq!(
            hash.len(),
            64,
            "role `{role_id}` must hold a full 64-char SHA-256 hash, not a placeholder"
        );
        assert!(
            hash.chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
            "role `{role_id}` hash must be lowercase hex"
        );
    }

    // Waived roles (spec.gather, spec.aggregator) hold live derived hashes:
    let gather_hash = contract_hash("spec.gather");
    let agg_hash = contract_hash("spec.aggregator");
    assert!(!gather_hash.is_empty());
    assert!(!agg_hash.is_empty());

    // Frozen-prose roles permanently hold "":
    for frozen in ALL_FROZEN_PROSE_ROLES {
        assert!(is_frozen_prose_role(frozen));
        assert_eq!(
            contract_hash(frozen),
            "",
            "frozen prose role `{frozen}` must hold empty contract hash"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Waiver registry per-role files, shrink-only, and refusal of loadability
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn waiver_registry_ships_per_role_entries_and_passes_shrink_only() {
    let entries = entries::all_entries();
    assert!(
        !entries.is_empty(),
        "per-role waiver entries must be present"
    );
    assert!(validate_shrink_only(&entries).is_ok());

    // Growing TOOL_LITERAL fails:
    let mut grown_tool = entries.clone();
    grown_tool.push(RoleWaiverEntry {
        role_id: "unauthorized.role",
        tool_literal: Some(ToolLiteralWaiver {
            role_id: "unauthorized.role",
            allowed_tools: &["read"],
        }),
        contract_frozen: None,
    });
    assert!(matches!(
        validate_shrink_only(&grown_tool),
        Err(WaiverValidationError::ListGrown {
            kind: "TOOL_LITERAL",
            ..
        })
    ));

    // Companion assertion: no loadability entry can be registered:
    assert!(matches!(
        refuse_loadability_waiver("spec.gather"),
        Err(WaiverValidationError::LoadabilityNotAWaiver(_))
    ));
}

#[test]
fn waiver_baseline_rules_enforced() {
    let entry = entries::spec_gather::entry();

    // 1. Creating an entry for a role whose migration has landed is refused:
    assert!(matches!(
        validate_creation_baseline("spec.gather", true, false, None, &entry),
        Err(WaiverValidationError::PostMigrationEntryRefused(_))
    ));

    // 2. Re-creating an entry is refused:
    assert!(matches!(
        validate_creation_baseline("spec.gather", false, true, None, &entry),
        Err(WaiverValidationError::RecreationRefused(_))
    ));

    // 3. Naming a tool the fixture does not contain is refused:
    let fixture_tools = ["read", "glob"]; // missing grep, search, etc.
    assert!(matches!(
        validate_creation_baseline("spec.gather", false, false, Some(&fixture_tools), &entry),
        Err(WaiverValidationError::ToolNotInFixture { .. })
    ));
}

// ─────────────────────────────────────────────────────────────────────────────
// CONTRACT_FROZEN composed-scope effect across all four tiers
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn contract_frozen_effect_is_composed_scope_across_all_four_tiers() {
    // spec.aggregator retains a CONTRACT_FROZEN waiver:
    assert!(is_contract_frozen("spec.aggregator"));

    // 1. Referencing `contract` is refused at ALL four tiers:
    for tier in ["base", "global", "workspace", "project"] {
        let mut bundle = TemplateBundle::new(format!("layer_{tier}.md"));
        bundle.add_source(
            format!("layer_{tier}.md"),
            format!("Layer {tier} referencing {{{{ contract }}}}"),
        );
        bundle.set_target("spec.aggregator", PersonaKind::Role, PERSONA_CONTEXT_V2);
        let val_err = bundle.validate();
        assert!(
            val_err.is_err(),
            "tier `{tier}` of CONTRACT_FROZEN role must NOT reference contract"
        );
        assert_eq!(val_err.unwrap_err().code, codes::UNKNOWN_REFERENCE);
    }

    // 2. Template without `contract` is valid (persona.check does not demand `{{ contract }}`):
    let mut valid_bundle = TemplateBundle::new("entry.md");
    valid_bundle.add_source("entry.md", "Frozen prose without contract reference");
    valid_bundle.set_target("spec.aggregator", PersonaKind::Role, PERSONA_CONTEXT_V2);
    assert!(
        valid_bundle.validate().is_ok(),
        "CONTRACT_FROZEN role does not demand `{{ contract }}`"
    );

    // 3. The migrated spec.gather role is no longer frozen:
    assert!(!is_contract_frozen("spec.gather"));
    // A template for a non-waived derived role that lacks {{ contract }} fails validate:
    let mut missing_contract_bundle = TemplateBundle::new("entry.md");
    missing_contract_bundle.add_source("entry.md", "Prompt text omitting contract");
    missing_contract_bundle.set_target("spec.gather", PersonaKind::Role, PERSONA_CONTEXT_V2);
    let missing_res = missing_contract_bundle.validate();
    assert!(
        missing_res.is_err(),
        "non-waived derived role demands {{ contract }}"
    );
    assert_eq!(missing_res.unwrap_err().code, codes::CONTRACT_MISSING);

    // 4. Non-waived derived role referencing {{ contract }} passes:
    let mut delivering_bundle = TemplateBundle::new("entry.md");
    delivering_bundle.add_source("entry.md", "Prompt text with {{ contract }}");
    delivering_bundle.set_target("spec.gather", PersonaKind::Role, PERSONA_CONTEXT_V2);
    assert!(delivering_bundle.validate().is_ok());
}

// ─────────────────────────────────────────────────────────────────────────────
// Build-time drift test pinning waived roles
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn build_time_drift_test_pins_each_waived_role_contract_hash() {
    let entries = entries::all_entries();
    for entry in &entries {
        if let Some(cf) = &entry.contract_frozen {
            let current = contract_hash(entry.role_id);
            if current != cf.pinned_contract_hash {
                panic!(
                    "contract drift detected for role `{}`: frozen span `{}` in content slice `{}` must be updated because contract hash moved from `{}` to `{}`",
                    entry.role_id, cf.frozen_span, cf.content_slice, cf.pinned_contract_hash, current
                );
            }
        }
    }

    // Drift test asserts nothing about frozen prose rows:
    for fp in ALL_FROZEN_PROSE_ROLES {
        assert!(find_contract_frozen_waiver(fp).is_none());
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Verbatim-contiguous delivery verifier unit coverage
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn verbatim_contiguous_delivery_verifier_unit_coverage() {
    let block = "```json\n{\"schema\":\"test-aggregator-v1\"}\n```";

    // 1. Passing verbatim contiguous block:
    let served = format!("PROMPT PREFIX\n\n{block}\n\nPROMPT SUFFIX");
    assert_eq!(verify_verbatim_contiguous_delivery(&served, block), Ok(()));

    // 2. Dead conditional (block omitted from served bytes):
    let dead_served = "PROMPT PREFIX\n\nPROMPT SUFFIX";
    assert_eq!(
        verify_verbatim_contiguous_delivery(dead_served, block),
        Err(VerbatimDeliveryError::MissingBlock {
            expected_bytes: block.len()
        })
    );

    // 3. Overridden inheritance block:
    let overridden_served = "PROMPT PREFIX\n\nOVERRIDDEN BLOCK TEXT\n\nPROMPT SUFFIX";
    assert_eq!(
        verify_verbatim_contiguous_delivery(overridden_served, block),
        Err(VerbatimDeliveryError::MissingBlock {
            expected_bytes: block.len()
        })
    );

    // 4. Truncated or reflowed filter:
    let truncated_block = &block[..15];
    let truncated_served = format!("PROMPT PREFIX\n\n{truncated_block}\n\nPROMPT SUFFIX");
    assert_eq!(
        verify_verbatim_contiguous_delivery(&truncated_served, block),
        Err(VerbatimDeliveryError::MissingBlock {
            expected_bytes: block.len()
        })
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Wiring reaching live dispatch
// ─────────────────────────────────────────────────────────────────────────────

fn standard_role_persona_md(role: &str, body: &str) -> String {
    format!(
        r#"---
name: {role}
version: 1
display_name: Test Role {role}
lifecycle: both
routing:
  iq: 80
  eq: 80
tools: []
identity:
  source: registry
activation:
  target: role
  contexts:
    - model_family: claude
      harness: opencode
release: 1.0.0
---
{body}
"#
    )
}

#[test]
fn test_send_site_cache_key_tracks_contract_hash() {
    let agg_cache = prefrontal_campaign::consult::runtime::get_consult_cache_value_for_kind(
        prefrontal_core::consult::ConsultKind::Spec,
        prefrontal_core::consult::ConsultPhase::Merge,
        "openai/gpt-5.6",
        Some("openai"),
    )
    .expect("spec merge cache value must be present");
    let agg_key = agg_cache["key"].as_str().expect("key must be string");
    let current_agg_hash = contract_hash("spec.aggregator");
    assert!(
        agg_key.contains(&current_agg_hash),
        "aggregator send-site cache key `{agg_key}` must carry the derived contract hash `{current_agg_hash}`"
    );

    let gather_cache = prefrontal_campaign::consult::runtime::get_consult_cache_value_for_kind(
        prefrontal_core::consult::ConsultKind::Verdict,
        prefrontal_core::consult::ConsultPhase::Gather,
        "openai/gpt-5.6",
        Some("openai"),
    )
    .expect("gather cache value must be present");
    let gather_key = gather_cache["key"].as_str().expect("key must be string");
    let current_gather_hash = contract_hash("spec.gather");
    assert!(
        gather_key.contains(&current_gather_hash),
        "gather send-site cache key `{gather_key}` must carry the derived contract hash `{current_gather_hash}`"
    );
}

#[test]
fn derived_contract_wiring_in_live_dispatch() {
    let root = prefrontal_test_support::scratch_root()
        .join(format!("role-contract-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&root);
    let store = open_migrated_for_tests(&dev_descriptor(
        "role-contract-test",
        root.join("store.db").to_string_lossy().to_string(),
    ))
    .unwrap();
    let actor = AuthenticatedActor {
        session_id: "test-session".to_string(),
        person: false,
    };

    let role_id = "spec.member";
    let base_prompt: &'static str = Box::leak(
        standard_role_persona_md(
            role_id,
            "ROLE INSTRUCTION PREFIX\n{{ contract }}\nROLE INSTRUCTION SUFFIX",
        )
        .into_boxed_str(),
    );

    with_test_embedded_role(role_id, base_prompt, || {
        let mut context = sample_role_context(role_id);
        context["agent"]["project"] = Value::Null;
        context["agent"]["workspace"] = Value::Null;
        let params = json!({
            "context_version": PERSONA_CONTEXT_V2,
            "kind": "role",
            "target": role_id,
            "context": context,
            "correlation": {
                "session_id": "session-live-1",
                "turn_id": "turn-1"
            }
        });

        let response = prefrontal_core_module::persona::ops::dispatch(
            "persona.material",
            params,
            Some(actor),
            &store,
        );

        assert_eq!(response["target"], "role:spec.member");
        let bytes_utf8 = response["bytes_utf8"].as_str().unwrap();
        let derived_contract = derive_contract(role_id).unwrap();

        // Contract reached live dispatch and rendered into served bytes:
        assert!(
            bytes_utf8.contains(&derived_contract.rendered),
            "served bytes must contain derived contract in live dispatch"
        );
        assert_eq!(
            response["contract_hash"], derived_contract.contract_hash,
            "wire response must carry the exact derived contract hash"
        );
        assert!(
            response["material_hash"].as_str().unwrap().len() == 64,
            "wire response must carry live material hash"
        );
    });
}
