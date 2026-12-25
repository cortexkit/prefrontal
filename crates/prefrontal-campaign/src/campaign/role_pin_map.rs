//! Campaign role pin map.
//!
//! Campaign pins retain served bytes and the immutable source/context inputs
//! required to re-render after a decoder or contract section change. Resume
//! publishes only a new contract binding; the authored source revision remains
//! unchanged and every successful replacement appends a ledger event.

use std::path::Path;

use prefrontal_core::campaign::{
    CampaignStore, CampaignStoreError, RebindCampaignRolePinContractInput,
};
use prefrontal_core::consult::ConsultStore;
use prefrontal_core_store::AlfonsoCoreStore;

use prefrontal_base::persona::manifest::ToolCatalog;
use prefrontal_base::persona::ops::CampaignPinResumer;
use prefrontal_base::persona::role::pin::material::PinnedRoleMaterial;
use prefrontal_base::persona::role::pin::resume::{
    reresolve_pin_contract, stale_contract_error, validate_pin_resume,
};
use prefrontal_base::persona::wire::{codes, WireError};

pub struct CampaignPinResume;

impl CampaignPinResumer for CampaignPinResume {
    fn resume(
        &self,
        store: &dyn CampaignStore,
        campaign_id: &str,
        role: &str,
        tool_catalog: &ToolCatalog,
        context: Option<&prefrontal_base::persona::PersonaContext>,
    ) -> Result<Option<PinnedRoleMaterial>, WireError> {
        resume_campaign_pin_with_context(store, campaign_id, role, tool_catalog, context)
    }
}

/// Retrieve a persisted campaign role pin from the CampaignStore.
pub fn load_campaign_pin(
    store: &dyn CampaignStore,
    campaign_id: &str,
    role_id: &str,
) -> Result<Option<PinnedRoleMaterial>, CampaignStoreError> {
    store
        .get_campaign_role_pin(campaign_id, role_id)
        .map(|option| option.map(PinnedRoleMaterial::from))
}

/// Resume a campaign pin, rebinding a changed contract when its source and
/// context were retained.
pub fn resume_campaign_pin(
    store: &dyn CampaignStore,
    campaign_id: &str,
    role_id: &str,
    tool_catalog: &ToolCatalog,
) -> Result<Option<PinnedRoleMaterial>, WireError> {
    resume_campaign_pin_with_context(store, campaign_id, role_id, tool_catalog, None)
}

/// Resume using current request facts before publishing any contract rebind.
/// Without request facts, only pins admitting any model family and any harness may be served.
pub fn resume_campaign_pin_with_context(
    store: &dyn CampaignStore,
    campaign_id: &str,
    role_id: &str,
    tool_catalog: &ToolCatalog,
    context: Option<&prefrontal_base::persona::context::PersonaContext>,
) -> Result<Option<PinnedRoleMaterial>, WireError> {
    let record = store
        .get_campaign_role_pin(campaign_id, role_id)
        .map_err(store_failure)?;
    let Some(record) = record else {
        return Ok(None);
    };
    let pinned = PinnedRoleMaterial::from(record.clone());
    let catalog_capture = record
        .source_capture_json
        .as_deref()
        .and_then(|raw| {
            prefrontal_base::persona::role::good::ComposedSourceSnapshot::from_json(raw).ok()
        })
        .is_some_and(|capture| {
            capture
                .layers
                .iter()
                .any(|layer| layer.tier == prefrontal_base::persona::role::roots::RoleTier::Catalog)
        });
    // Catalog sources must be selected and rendered with current declarations.
    // The built-in resume path cannot serve their previous rendered bytes.
    if pinned.has_disk_capture() || catalog_capture {
        return Ok(None);
    }
    if pinned.bytes_utf8.is_empty() {
        return Err(WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            format!("campaign pin for `{role_id}` has no retained prompt bytes"),
        ));
    }

    let outcome = validate_pin_resume(&pinned)?;
    pinned.require_admissible(context, Some(tool_catalog))?;
    if !outcome.contract_stale {
        return Ok(Some(pinned));
    }

    let (Some(context_version), Some(context_json), Some(source_capture_json)) = (
        record.context_version.as_deref(),
        record.context_json.as_deref(),
        record.source_capture_json.as_deref(),
    ) else {
        return Err(stale_contract_error(
            &pinned,
            Some("campaign pin predates retained source/context inputs".to_string()),
        ));
    };
    let rebound = reresolve_pin_contract(
        &pinned,
        context_version,
        context_json,
        source_capture_json,
        tool_catalog,
    )?;
    let input = RebindCampaignRolePinContractInput {
        campaign_id: campaign_id.to_string(),
        role_id: role_id.to_string(),
        source_revision_hash: pinned.source_revision_hash.clone(),
        context_hash: pinned.context_hash.clone(),
        old_contract_hash: pinned.contract_hash.clone(),
        new_contract_hash: rebound.contract_hash,
        old_source_capture_json: source_capture_json.to_string(),
        new_source_capture_json: rebound
            .source_capture_json
            .expect("rebound pin retains its source capture"),
        rendered_digest: rebound.rendered_digest,
        bytes_utf8: rebound.bytes_utf8,
        reason: "contract_stale".to_string(),
        created_at: now_ms(),
    };
    if let Err(error) = store.rebind_campaign_role_pin_contract(&input) {
        // Concurrent resumes converge on the first published binding rather than
        // turning a benign fence loss into a campaign failure.
        let winner = load_campaign_pin(store, campaign_id, role_id).map_err(store_failure)?;
        if let Some(winner) = winner {
            winner.require_admissible(context, Some(tool_catalog))?;
            if !validate_pin_resume(&winner)?.contract_stale {
                return Ok(Some(winner));
            }
        }
        return Err(store_failure(error));
    }
    load_campaign_pin(store, campaign_id, role_id)
        .map_err(store_failure)
        .and_then(|pin| {
            pin.ok_or_else(|| {
                WireError::new(
                    codes::PERSONA_STORE_FAILURE,
                    "campaign role pin disappeared after contract rebinding",
                )
            })
            .and_then(|pin| {
                pin.require_admissible(context, Some(tool_catalog))?;
                Ok(Some(pin))
            })
        })
}

/// The roles a spec campaign pins together at fire.
const SPEC_CAMPAIGN_ROLES: [&str; 3] = ["spec.gather", "spec.member", "spec.aggregator"];

/// Tools each spec campaign role is resolved with; roles not listed get none.
fn spec_campaign_role_tools(role: &str) -> &'static [&'static str] {
    match role {
        "spec.gather" => &[
            "read",
            "glob",
            "grep",
            "search",
            "outline",
            "zoom",
            "callgraph",
        ],
        "spec.aggregator" => &["emit_section"],
        _ => &[],
    }
}

/// Read the provider and model a spec campaign's role pins render under from
/// the caller's stored model list (`None` when the campaign has no consult row).
/// The persona context must name a model, and choosing one is routing's job, so
/// a missing, unreadable, empty or malformed list refuses the whole pin set
/// instead of rendering the roles for a model core picked on its own.
fn spec_campaign_pin_model(
    campaign_id: &str,
    available_models_json: Option<&str>,
) -> Result<(String, String), WireError> {
    let reason = match available_models_json {
        None => "it has no stored model list".to_string(),
        Some(json) => match serde_json::from_str::<Vec<String>>(json) {
            Err(_) => "its stored model list cannot be read".to_string(),
            Ok(models) => match models.first() {
                None => "its stored model list is empty".to_string(),
                Some(first) => match first.split_once('/') {
                    Some((provider, model)) if !provider.is_empty() && !model.is_empty() => {
                        return Ok((provider.to_string(), model.to_string()));
                    }
                    _ => {
                        format!("its first stored model \"{first}\" is not in provider/model form")
                    }
                },
            },
        },
    };
    Err(WireError::new(
        codes::PERSONA_ROLE_UNRESOLVED,
        format!(
            "Spec campaign {campaign_id} could not pin its role models: {reason}. Nothing was started. Fire it again; if this repeats, it is a core defect."
        ),
    ))
}

/// Facts shared by every spec campaign role's persona.material request. Minting
/// and fire capture both build their requests here so the two paths resolve the
/// roles under the same model, tools, demand and substrate.
struct SpecCampaignRoleRequests {
    actor: prefrontal_base::persona::wire::AuthenticatedActor,
    provider: String,
    model_id: String,
    substrate_project: Option<String>,
}

impl SpecCampaignRoleRequests {
    fn new(
        campaign_id: &str,
        caller_session: Option<&str>,
        available_models_json: Option<&str>,
    ) -> Result<Self, WireError> {
        let (provider, model_id) = spec_campaign_pin_model(campaign_id, available_models_json)?;
        Ok(Self {
            actor: prefrontal_base::persona::wire::AuthenticatedActor {
                session_id: caller_session.unwrap_or("operator").to_string(),
                person: false,
            },
            provider,
            model_id,
            substrate_project: None,
        })
    }

    fn params(&self, role: &str, invocation_id: &str) -> serde_json::Value {
        let context_value = prefrontal_base::persona::context::dispatch_context(
            prefrontal_base::persona::context::DispatchContextInputs {
                role,
                workload: "athena",
                provider: Some(&self.provider),
                model_id: Some(&self.model_id),
                variant: None,
                model_family: None,
                tools: spec_campaign_role_tools(role),
                mcp: &[],
                project_id: None,
                workspace_id: None,
                iq: 100,
                eq: 90,
                harness_override: None,
                substrate_project_id: self.substrate_project.as_deref(),
            },
        );
        serde_json::json!({
            "context_version": prefrontal_base::persona::context::v2::PERSONA_CONTEXT_V2,
            "kind": "role",
            "target": role,
            "context": context_value,
            "correlation": {
                "invocation_id": invocation_id,
            },
        })
    }
}

/// Mint spec role pins at campaign fire and retain the exact source capture and
/// canonical context used by the winning persona.material resolution.
pub fn mint_spec_campaign_role_pins(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    project_root: &Path,
    caller_session: Option<&str>,
    tool_catalog: &ToolCatalog,
) -> Result<(), WireError> {
    let consult = ConsultStore::get_consult(store, campaign_id)
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?;
    let requests = SpecCampaignRoleRequests::new(
        campaign_id,
        caller_session,
        consult
            .as_ref()
            .map(|consult| consult.available_models_json.as_str()),
    )?;
    let invocation_id = format!("campaign:{campaign_id}");
    for role in SPEC_CAMPAIGN_ROLES {
        let params = requests.params(role, &invocation_id);
        prefrontal_base::persona::ops::campaign_role_material(
            &requests.actor,
            &params,
            store,
            project_root,
            tool_catalog,
            campaign_id,
            None,
            Some(&CampaignPinResume),
        )
        .map_err(|error| {
            WireError::new(
                codes::PERSONA_ROLE_UNRESOLVED,
                format!(
                    "could not pin `{role}` for spec campaign `{campaign_id}`: {}",
                    error.message
                ),
            )
        })?;
        load_campaign_pin(store, campaign_id, role)
            .map_err(store_failure)?
            .ok_or_else(|| {
                WireError::new(
                    codes::PERSONA_ROLE_UNRESOLVED,
                    format!(
                        "persona.material did not persist `{role}` for spec campaign `{campaign_id}`"
                    ),
                )
            })?;
    }
    Ok(())
}

/// Freeze all role sources before the consult admission transaction. Recovery
/// publishes these records rather than resolving a later persona revision.
pub fn capture_spec_campaign_role_pins(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    project_root: &Path,
    caller_session: Option<&str>,
    tool_catalog: &ToolCatalog,
    available_models_json: &str,
) -> Result<Vec<prefrontal_base::persona::ops::CapturedCampaignRoleMaterial>, WireError> {
    let requests =
        SpecCampaignRoleRequests::new(campaign_id, caller_session, Some(available_models_json))?;
    let invocation_id = format!("call:fire-capture:{campaign_id}");
    let mut records = Vec::new();
    for role in SPEC_CAMPAIGN_ROLES {
        let params = requests.params(role, &invocation_id);
        records.push(
            prefrontal_base::persona::ops::capture_campaign_role_material(
                &requests.actor,
                &params,
                store,
                project_root,
                tool_catalog,
                campaign_id,
            )
            .map_err(|error| {
                WireError::new(
                    codes::PERSONA_ROLE_UNRESOLVED,
                    format!(
                        "could not capture `{role}` for spec campaign `{campaign_id}`: {}",
                        error.message
                    ),
                )
            })?,
        );
    }
    Ok(records)
}

/// Publish the frozen set using the store's first-writer-wins pin identity.
pub fn publish_spec_campaign_role_pins(
    store: &AlfonsoCoreStore,
    records: &[prefrontal_base::persona::ops::CapturedCampaignRoleMaterial],
) -> Result<(), WireError> {
    for captured in records {
        let record = &captured.pin;
        store
            .persist_campaign_role_pin(record)
            .map_err(store_failure)?;
        let retained = store
            .get_campaign_role_pin(&record.campaign_id, &record.role_id)
            .map_err(store_failure)?;
        if retained.as_ref() != Some(record) {
            return Err(WireError::new(
                codes::PERSONA_ROLE_UNRESOLVED,
                "fire role pin conflicts with its retained completion input",
            ));
        }
    }
    for captured in records {
        if let Some(good) = &captured.good_revision {
            prefrontal_base::persona::role::retention::publish_good_revision(store, good.clone());
        }
    }
    Ok(())
}

fn store_failure(error: CampaignStoreError) -> WireError {
    WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    #![allow(dead_code)]
    use crate::campaign::pin_test_support::INVALID_ROLE_SOURCE;
    use prefrontal_base::persona::role::embedded_base::TestRoleRevisions;
    use prefrontal_base::persona::test_support::{role_request, Env};
    use prefrontal_base::persona::wire::{AuthenticatedActor, OP_MATERIAL};
    use prefrontal_base::persona::{self, role};
    use prefrontal_core::{campaign::CampaignStore, manager::store::ManagerTaskStore};

    /// Store a consult row for `campaign_id` whose caller model list is
    /// `available_models_json`, written verbatim so a test can store a list the
    /// fire boundary would never produce.
    fn seed_consult(e: &Env, campaign_id: &str, available_models_json: &str) {
        rusqlite::Connection::open(e.root.join("store.db")).unwrap().execute(
            "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
             VALUES (?1, 'verdict', 'standalone', 'primary', 'operator', '/project', '{}', '{}', '[]', 'roster', ?2, '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            rusqlite::params![campaign_id, available_models_json],
        ).unwrap();
    }

    fn refusal(campaign_id: &str, reason: &str) -> String {
        format!(
            "Spec campaign {campaign_id} could not pin its role models: {reason}. Nothing was started. Fire it again; if this repeats, it is a core defect."
        )
    }

    fn assert_no_pins(e: &Env, campaign_id: &str) {
        for role in super::SPEC_CAMPAIGN_ROLES {
            assert!(
                e.store
                    .get_campaign_role_pin(campaign_id, role)
                    .unwrap()
                    .is_none(),
                "`{role}` must not be pinned for refused campaign `{campaign_id}`"
            );
        }
    }

    /// A campaign with no consult row refuses the direct mint, and each listed
    /// unusable stored model list refuses both the direct mint and the fire
    /// capture with the same message. The mint writes no pins, and neither path
    /// substitutes a model of its own.
    #[test]
    fn spec_campaign_pins_refuse_without_a_usable_stored_model() {
        let e = Env::new("pin-model-refusal");
        let catalog = persona::ToolCatalog::default();

        let missing =
            super::mint_spec_campaign_role_pins(&e.store, "no-consult", &e.project, None, &catalog)
                .expect_err("a campaign with no consult row has no model to pin under");
        assert_eq!(missing.code, persona::wire::codes::PERSONA_ROLE_UNRESOLVED);
        assert_eq!(
            missing.message,
            refusal("no-consult", "it has no stored model list")
        );
        assert_no_pins(&e, "no-consult");

        let cases = [
            (
                "unreadable",
                "not json",
                "its stored model list cannot be read".to_string(),
            ),
            ("empty", "[]", "its stored model list is empty".to_string()),
            (
                "bare",
                "[\"bare-model\",\"mock/model\"]",
                "its first stored model \"bare-model\" is not in provider/model form".to_string(),
            ),
            (
                "no-model",
                "[\"mock/\"]",
                "its first stored model \"mock/\" is not in provider/model form".to_string(),
            ),
        ];
        for (campaign_id, models, reason) in cases {
            seed_consult(&e, campaign_id, models);
            let minted = super::mint_spec_campaign_role_pins(
                &e.store,
                campaign_id,
                &e.project,
                None,
                &catalog,
            )
            .expect_err("mint must refuse an unusable stored model list");
            assert_eq!(minted.code, persona::wire::codes::PERSONA_ROLE_UNRESOLVED);
            assert_eq!(minted.message, refusal(campaign_id, &reason));
            assert_no_pins(&e, campaign_id);

            let captured = super::capture_spec_campaign_role_pins(
                &e.store,
                campaign_id,
                &e.project,
                None,
                &catalog,
                models,
            )
            .expect_err("capture must refuse an unusable model list");
            assert_eq!(captured.code, persona::wire::codes::PERSONA_ROLE_UNRESOLVED);
            assert_eq!(captured.message, refusal(campaign_id, &reason));
        }
    }

    /// Minting and fire capture resolve every role under the same context: the
    /// caller's first stored model, the role's tools and the same demand.
    #[test]
    fn spec_campaign_mint_and_capture_resolve_roles_under_one_context() {
        let e = Env::new("pin-shared-context");
        let catalog = persona::ToolCatalog::default();
        let models = "[\"mock/model\",\"other/model\"]";
        seed_consult(&e, "shared-context", models);
        super::mint_spec_campaign_role_pins(&e.store, "shared-context", &e.project, None, &catalog)
            .unwrap();
        let captured = super::capture_spec_campaign_role_pins(
            &e.store,
            "shared-context",
            &e.project,
            None,
            &catalog,
            models,
        )
        .unwrap();
        assert_eq!(captured.len(), super::SPEC_CAMPAIGN_ROLES.len());
        for (role, captured) in super::SPEC_CAMPAIGN_ROLES.into_iter().zip(captured) {
            let minted = e
                .store
                .get_campaign_role_pin("shared-context", role)
                .unwrap()
                .unwrap();
            assert_eq!(captured.pin.role_id, role);
            assert_eq!(captured.pin.context_json, minted.context_json, "{role}");
            assert_eq!(captured.pin.context_hash, minted.context_hash, "{role}");
            let context: serde_json::Value =
                serde_json::from_str(minted.context_json.as_deref().unwrap()).unwrap();
            assert_eq!(context["model"]["provider"], "mock", "{role}: {context}");
            assert_eq!(context["model"]["id"], "model", "{role}: {context}");
        }
    }

    #[test]
    fn athena_scaffolding_mint_pins_with_internal_authority_and_keeps_first_writer() {
        let e = Env::new("athena-internal-mint");
        let caller = "taskless-athena-caller";
        assert!(e.store.get_task_by_session(caller).unwrap().is_none());
        assert_eq!(
            persona::authz::classify_subject(
                &AuthenticatedActor {
                    session_id: caller.into(),
                    person: false,
                },
                &e.store
            )
            .unwrap(),
            persona::authz::PersonaSubject::HarnessRuntime {
                hosted_agent_id: None
            }
        );
        let catalog = persona::ToolCatalog::default();
        seed_consult(&e, "athena-mint", "[\"mock/model\"]");
        seed_consult(&e, "athena-fallback-caller", "[\"mock/model\"]");
        super::mint_spec_campaign_role_pins(
            &e.store,
            "athena-mint",
            &e.project,
            Some(caller),
            &catalog,
        )
        .unwrap();
        super::mint_spec_campaign_role_pins(
            &e.store,
            "athena-fallback-caller",
            &e.project,
            None,
            &catalog,
        )
        .unwrap();
        let revisions = TestRoleRevisions::default();
        let originals: Vec<_> = ["spec.gather", "spec.member", "spec.aggregator"]
            .into_iter()
            .map(|role| {
                let pin = e
                    .store
                    .get_campaign_role_pin("athena-mint", role)
                    .unwrap()
                    .unwrap();
                assert!(!pin.bytes_utf8.is_empty());
                assert!(pin.context_json.is_some());
                assert!(pin.source_capture_json.is_some());
                revisions.set(role, INVALID_ROLE_SOURCE);
                pin
            })
            .collect();
        role::clear_served_dispatch_cache();
        super::mint_spec_campaign_role_pins(
            &e.store,
            "athena-mint",
            &e.project,
            Some(caller),
            &catalog,
        )
        .unwrap();
        for original in originals {
            assert_eq!(
                e.store
                    .get_campaign_role_pin("athena-mint", &original.role_id)
                    .unwrap()
                    .unwrap(),
                original
            );
        }
        let refused = e.dispatch(
            OP_MATERIAL,
            role_request("spec.gather", "campaign:athena-mint"),
            caller,
        );
        assert_eq!(
            refused["error"]["code"],
            persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
        );
    }
}
