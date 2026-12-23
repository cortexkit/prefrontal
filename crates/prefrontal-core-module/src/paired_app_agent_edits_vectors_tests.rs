//! Samples of the purpose and persona edits a paired desktop sends to the
//! computer that holds the Fonso. The route is the one Callosum attests for a
//! paired app: management surface, Callosum's reserved principal, and a
//! `fed-app:<fingerprint>` harness. A paired computer uses the same principal
//! with a `fed-computer:` harness and is not admitted.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
use prefrontal_core_module::persona_selection_test_support::{
    default_persona_pin, publish_catalog,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, FrameType, Principal};

use crate::{RouteBindRequest, RouteHandle, RouteTarget};

const APP: &str = "fed-app:1010101010101010";
const COMPUTER: &str = "fed-computer:3030303030303030";
// Stand-in ids, not copied from a live store. The sixteen hex digits after
// `agent_` begin with 000000 so they read as placeholders, not as identities
// from a running computer.
const HELD: &str = "agent_0000000000000001";
const ABSENT: &str = "agent_0000000000000002";
const PURPOSE: &str = "Review the next release";
const DIRECTORY: &str = "paired-app-agent-edits-v1";

type Samples = BTreeMap<String, Value>;

fn callosum() -> Principal {
    Principal::Reserved {
        module_id: "callosum".into(),
    }
}

async fn bind(module: &mut ModuleHarness, channel: u16, harness: &str) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new(harness, "ckdesk-paired"),
            )
            .with_principal(callosum()),
        )
        .await
}

struct Capture {
    module: ModuleHarness,
    samples: Samples,
}

impl Capture {
    async fn call(
        &mut self,
        route: RouteHandle,
        class: &str,
        harness: &str,
        name: &str,
        method: &str,
        params: Value,
    ) -> Value {
        let request = json!({"method": method, "params": params});
        let corr = self
            .module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let frame = self.module.next_frame().await.expect("module connection");
                if frame.header.channel == route.channel && frame.header.corr == corr {
                    break frame;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no reply to {name}"));
        let reply: Value = serde_json::from_slice(&frame.body).unwrap_or_else(|error| {
            panic!(
                "{name} reply is not JSON ({error}): {}",
                String::from_utf8_lossy(&frame.body)
            )
        });
        let frame_label = match frame.header.ty {
            FrameType::Response => "response",
            FrameType::Error => "error",
            other => panic!("{name} unexpected frame {other:?}: {reply}"),
        };
        let sample = json!({
            "frame": frame_label,
            "reply": reply,
            "request": request,
            "route": {
                "class": class,
                "harness": harness,
                "principal": "reserved:callosum"
            }
        });
        assert!(
            self.samples
                .insert(format!("{name}.json"), sample)
                .is_none(),
            "duplicate sample {name}"
        );
        reply
    }
}

fn seed_held_head(store: &prefrontal_core_store::AlfonsoCoreStore) {
    store
        .with_board_write_for_test(|conn| {
            // A head must name a project. The id is a stand-in and is not served
            // in these replies.
            conn.execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) \
                 VALUES(?1,'Fixture Fonso','fixture','head','project-fixture',1,1)",
                [HELD],
            )?;
            Ok(())
        })
        .unwrap();
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn pin(samples: Samples) {
    let update = std::env::var_os("UPDATE_PAIRED_APP_AGENT_EDITS_VECTORS").is_some();
    // A relative output path is from the repository root. The test process
    // starts in the crate directory, so leaving it relative to the current
    // directory would write the samples beside the crate.
    let root = match std::env::var_os("PAIRED_APP_AGENT_EDITS_VECTORS_OUTPUT") {
        Some(path) if update => {
            let path = PathBuf::from(path);
            if path.is_absolute() {
                path
            } else {
                repo_root().join(path)
            }
        }
        _ => repo_root().join("test-vectors").join(DIRECTORY),
    };
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, sample) in samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(&name)).unwrap_or_else(|error| {
                panic!("read {} ({error})", root.join(&name).display())
            }),
            bytes,
            "{name}"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[tokio::test]
async fn paired_app_agent_edits_vectors_match_real_handlers() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed_held_head(&state.store);
    publish_catalog(&state.manager, &root, &[default_persona_pin(&root)]).await;
    assert!(state.store.get_agent_row(ABSENT).unwrap().is_none());

    let mut capture = Capture {
        module: ModuleHarness::start(|_| handler.clone(), []).await,
        samples: BTreeMap::new(),
    };
    let app = bind(&mut capture.module, 1, APP).await;
    let computer = bind(&mut capture.module, 2, COMPUTER).await;

    let choices_params = json!({"agentId": HELD});
    let choices = capture
        .call(
            app,
            "app",
            APP,
            "agent.persona_choices",
            "agent.persona_choices",
            choices_params.clone(),
        )
        .await;
    let listed = choices["result"]["choices"].as_array().unwrap();
    assert_eq!(listed.len(), 1, "{choices}");
    assert_eq!(listed[0]["id"], DEFAULT_HEAD_PERSONA);
    assert_eq!(listed[0]["current"], true);
    assert_eq!(listed[0]["selectable"], true);

    let purpose_params = json!({"agent_id": HELD, "purpose": PURPOSE});
    let set_purpose = capture
        .call(
            app,
            "app",
            APP,
            "agent.set_purpose",
            "agent.set_purpose",
            purpose_params.clone(),
        )
        .await;
    assert_eq!(
        set_purpose["result"],
        json!({"agent_id": HELD, "purpose": PURPOSE})
    );
    let missing_purpose = capture
        .call(
            app,
            "app",
            APP,
            "agent.set_purpose.agent_not_found",
            "agent.set_purpose",
            json!({"agent_id": ABSENT, "purpose": PURPOSE}),
        )
        .await;
    assert_eq!(
        missing_purpose["code"], "agent_not_found",
        "{missing_purpose}"
    );
    assert!(missing_purpose.get("result").is_none());

    let persona_params = json!({"agent_id": HELD, "persona": "swe-head"});
    let set_persona = capture
        .call(
            app,
            "app",
            APP,
            "agent.set_persona",
            "agent.set_persona",
            persona_params.clone(),
        )
        .await;
    assert_eq!(
        set_persona["result"],
        json!({"agent_id": HELD, "persona": "swe-head", "plan_sent": false})
    );
    // Desktop always sends apply. next_refresh leaves the stored choice for the
    // head's next plan rebuild. now asks a runner that has already taken this
    // head's session to apply the plan immediately. This fixture has no runner
    // hosting the head, so now stores the choice and reports plan_sent false
    // instead of refusing.
    let stored = json!({"agent_id": HELD, "persona": "swe-head", "plan_sent": false});
    for (name, apply) in [
        ("agent.set_persona.next_refresh", "next_refresh"),
        ("agent.set_persona.now", "now"),
    ] {
        let reply = capture
            .call(
                app,
                "app",
                APP,
                name,
                "agent.set_persona",
                json!({"agent_id": HELD, "persona": "swe-head", "apply": apply}),
            )
            .await;
        assert_eq!(reply["result"], stored, "{name}: {reply}");
    }
    let missing_persona = capture
        .call(
            app,
            "app",
            APP,
            "agent.set_persona.agent_not_head",
            "agent.set_persona",
            json!({"agent_id": ABSENT, "persona": "swe-head"}),
        )
        .await;
    assert_eq!(
        missing_persona["code"], "agent_not_head",
        "{missing_persona}"
    );
    assert!(missing_persona.get("result").is_none());

    // Admission refuses the paired computer before the handler looks the Fonso
    // up, so these are not the not-held replies above.
    for (name, method, params) in [
        (
            "agent.set_purpose.refused-computer",
            "agent.set_purpose",
            purpose_params,
        ),
        (
            "agent.persona_choices.refused-computer",
            "agent.persona_choices",
            choices_params,
        ),
        (
            "agent.set_persona.refused-computer",
            "agent.set_persona",
            persona_params,
        ),
    ] {
        let reply = capture
            .call(computer, "computer", COMPUTER, name, method, params)
            .await;
        assert_eq!(
            reply["code"], "operator_carrier_required",
            "{name}: {reply}"
        );
        assert!(reply.get("result").is_none());
    }

    assert_eq!(capture.samples.len(), 10);
    capture.module.shutdown().await;
    pin(capture.samples);
}
