use super::*;
use prefrontal_core_store::agent_details::ModuleSidekickCaller;
use prefrontal_core_store::session_scope::NewSidekickScope;
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_protocol::Principal;

const OP: &str = "worker.describe";
const HEAD_ID: &str = "agent_eeeeeeee";
const HEAD_NAME: &str = "Worker owner";
const ITEM_ID: &str = "wi_describe";

struct Scopes {
    head: String,
    mason: String,
    sidekick: String,
    module_sidekick: String,
    consult: String,
    campaign: String,
    follow_up: String,
}

fn seed(store: &AlfonsoCoreStore, now: i64) -> Scopes {
    store.ensure_local_machine_binding().unwrap();
    store.with_board_write_for_test(|c| {
        c.execute_batch(
            "INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
               SELECT 'agent_eeeeeeee','Worker owner','fixture','assistant',machine_id,'opencode','{\"server\":\"server\",\"session\":\"head-describe\",\"version\":1}',0,'live',100,100
                 FROM machine_binding WHERE binding_kind='local' LIMIT 1;
             INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at)
               VALUES('bg_describe','head-describe','mason-describe','Do not use the execution description','opencode','running','running',100,100,100);
             INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at)
               VALUES('wi_describe','task','Restore the index','Rebuild the broken index. Then verify it.','in_progress','head-describe',100,100);
             INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
               VALUES('x_describe','wi_describe','bg_describe',100,'/fixture');
             INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,
                                 resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
               VALUES('ct_describe','verdict','primary','head-describe','/fixture','{\"prompt\":\"Check the queue. Then report.\"}','{}','gather',0,0,100,100,'/fixture','project_fixture',0),
                     ('ct_campaign','spec','primary','head-describe','/fixture','{\"prompt\":\"Choose cache keys. Then report.\"}','{}','merge',0,0,100,100,'/fixture','project_fixture',0);
             INSERT INTO spec_draft_snapshot(consult_id,draft_path,draft_digest,draft_bytes,created_at)
               VALUES('ct_campaign','/fixture/draft.md',lower(hex(zeroblob(32))),CAST('# Cache-key rollout' AS BLOB),100);",
        )?;
        for (consult, kind, phase, subject) in [
            ("ct_describe", "verdict", "gather", "gather-0"),
            ("ct_campaign", "spec", "merge", "spec-aggregator"),
        ] {
            c.execute(
                "INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                                         payload_digest,registry_context_json,session_id,send_id,state,next_action_at,created_at,model_key,replacement_n)
                   VALUES(?1,?1,?2,?3,0,?4,1,0,'digest','{\"repositorySession\":{\"version\":1}}',?1,?1,'prepared',100,100,'fixture/model',0)",
                [consult, kind, phase, subject],
            )?;
        }
        Ok(())
    }).unwrap();
    store
        .reconcile_session_scopes(now, 12 * 60 * 60 * 1000)
        .unwrap();
    let head = store
        .session_scope_for_agent(HEAD_ID)
        .unwrap()
        .unwrap()
        .scope_ref;
    let mason = store
        .session_scope_for_task("bg_describe")
        .unwrap()
        .unwrap()
        .scope_ref;
    let consult = store
        .register_attempt_session_scope_at("ct_describe", "/fixture", now)
        .unwrap()
        .unwrap()
        .scope_ref;
    let campaign = store
        .register_attempt_session_scope_at("ct_campaign", "/fixture", now)
        .unwrap()
        .unwrap()
        .scope_ref;
    let follow_up = store
        .register_consult_follow_up_scope_at("ct_describe", "/fixture", now)
        .unwrap()
        .unwrap()
        .scope_ref;
    store
        .record_agent_sidekick_request(
            "sk_describe",
            HEAD_ID,
            "Do not use the stored fallback",
            None,
            r#"[{"map":"Trace the retry queue. Then report."}]"#,
            now,
        )
        .unwrap();
    store
        .record_module_sidekick_request(
            "sk_module",
            ModuleSidekickCaller {
                module_id: "fixture-module",
                session: "module-session",
                placement: &Default::default(),
                project_id: None,
            },
            "Do not use the stored fallback",
            Some("Read the retry policy"),
            r#"[{"explore":"Find the policy."}]"#,
            now,
        )
        .unwrap();
    let sidekick_scope = |request_id: &str, session: &str, parent_ref| {
        store
            .register_sidekick_session_scope(
                &NewSidekickScope {
                    session: session.into(),
                    request_id: request_id.into(),
                    task_position: 1,
                    binding_root: "/fixture".into(),
                    tools_json: "{}".into(),
                    parent_ref,
                    expires_at_ms: None,
                },
                now,
            )
            .unwrap()
            .unwrap()
            .scope_ref
    };
    let sidekick = sidekick_scope("sk_describe", "sidekick-describe", Some(mason.clone()));
    let module_sidekick = sidekick_scope("sk_module", "sidekick-module", None);
    Scopes {
        head,
        mason,
        sidekick,
        module_sidekick,
        consult,
        campaign,
        follow_up,
    }
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    principal: Option<Principal>,
) -> RouteHandle {
    let mut bind = RouteBindRequest::new(
        RouteHandle::detached(serial, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new("cingulate", "worker-describe"),
    );
    bind.principal = principal;
    module.bind_route(bind).await
}

async fn request(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> (FrameType, Value) {
    let payload = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let corr = module.send_request(route, payload).await;
    let reply = module.read_reply(route, corr).await;
    (
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}

#[tokio::test]
async fn worker_describe_admission_and_query_registration() {
    assert!(ManagerRuntime::handles(OP));
    let rows: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|row| row.name == OP)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    assert!(rows[0].description.is_some());

    let (handler, _) = super::bind_identity_tests::initialized_handler_at();
    let manager = &handler.state().unwrap().manager;
    assert_eq!(
        manager
            .dispatch(OP, json!({"scope_ref":"unknown"}))
            .await
            .unwrap_err()
            .code,
        "unauthorized_caller"
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (serial, principal) in [
        (970, None),
        (971, Some(Principal::Unverified)),
        (972, Some(Principal::Direct)),
        (973, Some(reserved("broca"))),
        (974, Some(reserved("reserved:cingulate"))),
    ] {
        let route = bind(&mut module, serial, principal).await;
        let (ty, reply) = request(
            &mut module,
            route,
            OP,
            json!({"scope_ref":"unknown","principal":"reserved:cingulate"}),
        )
        .await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "unauthorized_caller", "{reply}");
    }
    let route = bind(&mut module, 975, Some(reserved("cingulate"))).await;
    for params in [json!({}), json!({"scope_ref":1}), json!({"scope_ref":" "})] {
        let (ty, reply) = request(&mut module, route, OP, params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "invalid_request", "{reply}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn worker_describe_vectors_match_real_serving_handler() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;

    let (handler, _) = super::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    let now = prefrontal_base::clock::now_ms();
    let scopes = seed(store, now);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let cingulate = bind(&mut module, 980, Some(reserved("cingulate"))).await;
    let broca = bind(&mut module, 981, Some(reserved("broca"))).await;

    let description = |kind, title| {
        json!({
            "kind": kind, "title": title, "head_agent_id": HEAD_ID, "head_name": HEAD_NAME,
        })
    };
    let mut mason = description("mason", "Restore the index");
    mason["work_item_id"] = json!(ITEM_ID);
    let sidekick = description("sidekick", "Trace the retry queue. Then report.");
    let mut ended = sidekick.clone();
    ended["ended"] = json!(true);
    let missing = "00000000000000000000000000000000";

    let mut vectors = BTreeMap::new();
    for (sample, route, principal, reference, expected) in [
        (
            "mason",
            cingulate,
            "cingulate",
            scopes.mason.as_str(),
            Ok(mason),
        ),
        (
            "sidekick",
            cingulate,
            "cingulate",
            scopes.sidekick.as_str(),
            Ok(sidekick),
        ),
        (
            "module-sidekick",
            cingulate,
            "cingulate",
            scopes.module_sidekick.as_str(),
            Ok(json!({
                "kind":"sidekick", "title":"Read the retry policy", "module_id":"fixture-module",
            })),
        ),
        (
            "consult-seat",
            cingulate,
            "cingulate",
            scopes.consult.as_str(),
            Ok(description("consult_seat", "Check the queue. · Gather")),
        ),
        (
            "campaign-seat",
            cingulate,
            "cingulate",
            scopes.campaign.as_str(),
            Ok(description(
                "campaign_seat",
                "Cache-key rollout · Aggregate",
            )),
        ),
        (
            "consult-follow-up",
            cingulate,
            "cingulate",
            scopes.follow_up.as_str(),
            Ok(description(
                "consult_seat",
                "Check the queue. · Follow-up reader",
            )),
        ),
        (
            "head",
            cingulate,
            "cingulate",
            scopes.head.as_str(),
            Ok(description("head", HEAD_NAME)),
        ),
        (
            "ended",
            cingulate,
            "cingulate",
            scopes.sidekick.as_str(),
            Ok(ended),
        ),
        (
            "expired",
            cingulate,
            "cingulate",
            scopes.sidekick.as_str(),
            Err("scope_unknown"),
        ),
        (
            "unknown",
            cingulate,
            "cingulate",
            missing,
            Err("scope_unknown"),
        ),
        (
            "refused",
            broca,
            "broca",
            scopes.mason.as_str(),
            Err("unauthorized_caller"),
        ),
    ] {
        if sample == "ended" {
            assert!(store
                .release_sidekick_session_scope("sidekick-describe", now)
                .unwrap());
        } else if sample == "expired" {
            // Exercise the visibility cutoff even if a bounded prune has not reached this row.
            let expired = now - 31 * 24 * 60 * 60 * 1000;
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE session_scope SET removed_at=?1 WHERE scope_ref=?2",
                        (expired, reference),
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        let (ty, mut reply) = request(&mut module, route, OP, json!({"scope_ref":reference})).await;
        let normalized = match expected {
            Ok(mut expected) => {
                assert_eq!(ty, FrameType::Response, "{sample}: {reply}");
                expected["scope_ref"] = json!(reference);
                assert_eq!(reply["result"], expected, "{sample}");
                // Scope registration mints a random ref; keep one stable ref per subject.
                let normalized = match sample {
                    "mason" => "11111111111111111111111111111111",
                    "sidekick" | "ended" => "22222222222222222222222222222222",
                    "module-sidekick" => "33333333333333333333333333333333",
                    "consult-seat" => "44444444444444444444444444444444",
                    "campaign-seat" => "55555555555555555555555555555555",
                    "consult-follow-up" => "66666666666666666666666666666666",
                    "head" => "77777777777777777777777777777777",
                    _ => unreachable!(),
                };
                reply["result"]["scope_ref"] = json!(normalized);
                normalized
            }
            Err(code) => {
                assert_eq!(ty, FrameType::Error, "{sample}: {reply}");
                assert_eq!(reply["code"], code, "{sample}: {reply}");
                match sample {
                    "expired" => "22222222222222222222222222222222",
                    "refused" => "11111111111111111111111111111111",
                    _ => missing,
                }
            }
        };
        vectors.insert(
            format!("{sample}.json"),
            json!({
                "request":{"method":OP,"params":{"scope_ref":normalized}},
                "route":{"principal":format!("reserved:{principal}"),"surface":"management"},
                "reply":reply,
            }),
        );
    }
    module.shutdown().await;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/worker-describe-v1");
    let update = std::env::var_os("UPDATE_WORKER_DESCRIBE_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(&name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
