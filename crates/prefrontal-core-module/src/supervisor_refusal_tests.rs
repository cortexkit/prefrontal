//! Entorhinal's published workspace-head supervisor refusals reach the app with
//! their `detail` intact, decoded from the exact sample bytes.

use super::*;

#[test]
fn published_supervisor_refusals_reach_the_app_with_their_detail() {
    use sha2::{Digest, Sha256};

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SetReply {
        generation: i64,
        incarnation: String,
        supervisor_agent_id: Option<String>,
    }

    let samples: [(&[u8], &str); 2] = [
        (include_bytes!("../../../test-vectors/entorhinal-agent-supervisor-v1/agent-supervisor-v1/agent-set-supervisor.json"), "fa0a32218df83aedf8ccaa77969fe7268b31dee4e9a60dafbed1e544be401598"),
        (include_bytes!("../../../test-vectors/entorhinal-agent-supervisor-v1/agent-supervisor-v1/fleet-not-ready.json"), "58070031d794f20245b2462f07c9c2b1456cfff53f79810c3a882b65e82e0590"),
    ];
    let mut set_replies = Vec::new();
    let mut refusals = Vec::new();
    for (bytes, hash) in samples {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
        let records: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        for record in records {
            let reply = &record["reply"];
            if let Some(result) = reply.get("result") {
                let result: SetReply = serde_json::from_value(result.clone()).unwrap();
                assert_eq!(record["op"], "agent.set_supervisor");
                assert_eq!(result.incarnation, "0123456789abcdef");
                assert_eq!(
                    json!(result.supervisor_agent_id),
                    record["request"]["supervisor_agent_id"]
                );
                set_replies.push(result.generation);
            } else {
                let body: subc_protocol::ErrorBody = serde_json::from_value(reply.clone()).unwrap();
                let HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                } = registry_error_outcome(agent_registry_ops::RegistryOpError::upstream(body))
                else {
                    panic!("lost the published refusal detail: {reply}");
                };
                assert_eq!(
                    json!({"code":code,"message":message,"detail":detail}),
                    *reply
                );
                refusals.push(code);
            }
        }
    }
    assert_eq!(set_replies, [6, 7]);
    assert_eq!(
        refusals,
        [
            "supervisor_cycle",
            "invalid_supervisor",
            "has_reports",
            "fleet_not_ready"
        ]
    );
}
