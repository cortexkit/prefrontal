use super::runtime;
use serde_json::{json, Value};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_registry_identity_reads_succeed_during_flow_ensure_writes() {
    use prefrontal_core_store::flow_instance::{InstanceOp, InstanceReply};
    const BURST: usize = 27;
    const READERS: usize = 4;
    const PACKAGE: &str = "board-tidy";

    let rt = runtime();
    let wire: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/agent-identity/wire.json"
    ))
    .unwrap();
    let mut snapshot = wire["snapshot"].clone();
    let mut agents = Vec::new();
    let mut claims = Vec::new();
    let mut ids = Vec::new();
    for i in 0..BURST {
        let id = format!("agent_{i:08x}");
        let name = format!("Agent {i}");
        let mut agent = snapshot["agents"][0].clone();
        agent["agent_id"] = json!(id);
        agent["name"] = json!(name);
        agent["role"] = json!("assistant");
        agent["project_id"] = Value::Null;
        agents.push(agent);
        claims.push(
            json!({"claim_id":i+1, "agent_id":id, "namespace_kind":"assistant",
            "namespace_key":"global", "normalized_name":name.to_lowercase(),
            "name_normalization_version":1, "display_name":name, "claimed_at_ms":1,
            "released_at_ms":null}),
        );
        ids.push(id);
    }
    snapshot["agents"] = json!(agents);
    snapshot["claims"] = json!(claims);
    let epoch = rt.store.begin_agent_identity_sync("ensure-burst").unwrap();
    rt.store
        .replace_agent_identity_snapshot(&serde_json::from_value(snapshot).unwrap(), epoch, 2)
        .unwrap();
    rt.activate_agent_identity_replica().unwrap();

    let manifest = json!({"id":PACKAGE,"version":1,"ops":[]}).to_string();
    let hash = prefrontal_core_store::flow_install::code_hash("// script\n", &manifest);
    rt.store
        .register_flow_package(PACKAGE, 1, &hash, &manifest, 3)
        .unwrap();
    let flows = ids
        .iter()
        .map(|id| {
            rt.store
                .upsert_flow_instance(PACKAGE, id, Some(1), None, 4)
                .unwrap()
                .flow_id
        })
        .collect::<Vec<_>>();

    let writes_before = rt.store.writer_access_call_count();
    let start = Arc::new(tokio::sync::Barrier::new(READERS + 1));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..READERS {
        let (rt, start, ids) = (rt.clone(), start.clone(), ids.clone());
        tasks.spawn(async move {
            for _ in 0..BURST {
                start.wait().await;
                let reply = rt
                    .dispatch_agent_registry(
                        crate::agent_registry_ops::OP_LIST,
                        json!({"activated_only":true,"limit":200}),
                    )
                    .await
                    .unwrap();
                assert_eq!(reply["incarnation"], "0123456789abcdef");
                assert_eq!(reply["generation"], 7);
                let agents = reply["agents"].as_array().unwrap();
                assert_eq!(agents.len(), ids.len());
                for (agent, id) in agents.iter().zip(&ids) {
                    assert_eq!(agent["agent_id"], id.as_str());
                    assert_eq!(agent["agent_generation"], 4);
                }
            }
        });
    }
    let store = rt.store.clone();
    tasks.spawn(async move {
        for (i, flow) in flows.into_iter().enumerate() {
            start.wait().await;
            let store = store.clone();
            tokio::task::spawn_blocking(move || {
                let now = 5 + i as i64 * 2;
                let marker = store
                    .commit_flow_instance_marker_with_owner(
                        &flow,
                        InstanceOp::Ensure { version: 1 },
                        now,
                        true,
                    )
                    .unwrap();
                store
                    .record_flow_instance_reply(
                        &flow,
                        marker.generation,
                        InstanceReply::Applied,
                        now + 1,
                    )
                    .unwrap();
            })
            .await
            .unwrap();
        }
    });
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    assert_eq!(
        rt.store.writer_access_call_count() - writes_before,
        2 * BURST
    );
}
