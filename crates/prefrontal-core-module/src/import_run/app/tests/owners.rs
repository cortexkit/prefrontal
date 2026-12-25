use std::collections::HashMap;
use std::sync::Mutex;

use prefrontal_base::agent_identity_relay::{IdentityRelay, RelayFailure};
use prefrontal_base::import_run::{
    detail_with_owner_message, OwnerCall, OwnerOutcome, OwnerRequest, Owners,
};
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityAvatar, IdentityClaim, IdentitySnapshot,
};
use prefrontal_core_store::agent_registry::AgentRole;
use subc_protocol::ErrorBody;

use super::*;

type Cached<T> = Mutex<HashMap<String, (Value, T)>>;

pub(super) struct Relay {
    store: Arc<AlfonsoCoreStore>,
    snapshot: Mutex<IdentitySnapshot>,
    replies: Cached<Result<Value, ErrorBody>>,
    project_workspaces: Mutex<HashMap<String, Option<String>>>,
}

impl Relay {
    pub(super) fn new(store: Arc<AlfonsoCoreStore>) -> Self {
        let relay = Self {
            store,
            snapshot: Mutex::new(IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
                agents: vec![],
                claims: vec![],
            }),
            replies: Mutex::default(),
            project_workspaces: Mutex::default(),
        };
        relay.deposit(&relay.snapshot.lock().unwrap());
        relay.store.activate_agent_identity_replica(3).unwrap();
        relay
    }

    fn deposit(&self, snapshot: &IdentitySnapshot) {
        let epoch = self
            .store
            .begin_agent_identity_sync("import app fixture")
            .unwrap();
        self.store
            .replace_agent_identity_snapshot(snapshot, epoch, snapshot.generation + 1)
            .unwrap();
    }

    pub(super) fn set_project_workspace(&self, project: &str, workspace: Option<&str>) {
        self.project_workspaces
            .lock()
            .unwrap()
            .insert(project.into(), workspace.map(str::to_owned));
    }

    fn reply(&self, method: &str, body: &Value, key: &str) -> Result<Value, ErrorBody> {
        let mut snapshot = self.snapshot.lock().unwrap();
        if method == "agent.set_avatar" {
            match body["type"].as_str().unwrap() {
                "creature.classic" => {
                    assert_eq!(body["version"], 2);
                    if body["genome"] == "ab" {
                        return Err(ErrorBody::new(
                            "invalid_request",
                            "The genome has the wrong length for that avatar type.",
                        ));
                    }
                    assert_eq!(body["genome"], "01".repeat(1024));
                }
                "creature.sprouts" => {
                    assert_eq!(body["version"], 1);
                    assert_eq!(body["genome"], "0123456789abcdef".repeat(2048));
                }
                other => panic!("unexpected avatar type: {other}"),
            }
            return Ok(
                json!({"avatar": {"type": body["type"], "genome": body["genome"], "version": body["version"]}, "applied": true,
                "incarnation": snapshot.incarnation, "generation": snapshot.generation}),
            );
        }
        if method == "catalog.hire_prepare" {
            let has_head = snapshot.agents.iter().any(|agent| {
                agent.role == AgentRole::Head
                    && agent.project_id.as_deref() == body["project_id"].as_str()
            });
            let agent_id = if has_head {
                format!("agent_hire_{}", snapshot.generation + 1)
            } else {
                HEAD.into()
            };
            return Ok(json!({"already": true, "agent_id": agent_id,
                "persona": {"name": body["package"], "version": "1.2.4"}}));
        }
        assert_eq!(method, "agent.create");
        if matches!(body["role"].as_str(), Some("head" | "hiree"))
            && (body["project_id"].as_str().is_none() || body.get("workspace_id").is_some())
        {
            return Err(ErrorBody::new(
                "invalid_role_shape",
                "role does not match project_id and workspace_id",
            ));
        }
        let name = text(body, "name");
        let tag = text(body, "tag");
        let code = match (name.as_str(), tag.as_str()) {
            ("Taken", _) => Some("name_conflict"),
            ("?", _) => Some("invalid_name"),
            (_, "OWNER-INVALID") => Some("invalid_tag"),
            _ => None,
        };
        if let Some(code) = code {
            let mut error = ErrorBody::new(code, "private owner text");
            if code == "name_conflict" {
                error.detail = Some(json!({"holder": "agent_existing"}));
            }
            return Err(error);
        }
        let project_id = text(body, "project_id");
        let workspace_id = self
            .project_workspaces
            .lock()
            .unwrap()
            .get(&project_id)
            .expect("project must be registered in the relay fixture")
            .clone()
            .ok_or_else(|| {
                ErrorBody::new("unresolved_workspace", "project has no resolved workspace")
            })?;
        snapshot.generation += 1;
        let generation = snapshot.generation;
        let is_head = body["role"] == "head";
        let agent_id = if is_head {
            HEAD.into()
        } else {
            format!("agent_hire_{generation}")
        };
        snapshot.agents.push(IdentityAgent {
            agent_id: agent_id.clone(),
            name: name.clone(),
            name_version: 1,
            name_normalization_version: 1,
            tag: tag.clone(),
            labels: vec![],
            role: if is_head {
                AgentRole::Head
            } else {
                AgentRole::Hiree
            },
            project_id: Some(project_id.clone()),
            workspace_id: Some(workspace_id.clone()),
            avatar: Some(IdentityAvatar {
                genome: "cd".repeat(1024),
                avatar_type: "creature.classic".into(),
                version: Some(2),
            }),
            github_identity: None,
            status: "live".into(),
            merged_into: None,
            supervisor_agent_id: body["supervisor_agent_id"].as_str().map(str::to_owned),
            request_key: Some(key.into()),
            created_at_ms: 1,
            updated_at_ms: 1,
            terminal_at_ms: None,
            agent_generation: 1,
        });
        snapshot.claims.push(IdentityClaim {
            claim_id: generation,
            agent_id: agent_id.clone(),
            namespace_kind: "workspace".into(),
            namespace_key: workspace_id.clone(),
            normalized_name: name.to_lowercase(),
            name_normalization_version: 1,
            display_name: name.clone(),
            claimed_at_ms: 1,
            released_at_ms: None,
        });
        self.deposit(&snapshot);
        let mut reply = json!({"agent": {"agent_id": agent_id, "name": name, "name_version": 1,
            "tag": tag, "role": body["role"], "project_id": project_id, "workspace_id": workspace_id,
            "labels": [], "created_at": 1, "agent_generation": 1}, "incarnation": snapshot.incarnation, "generation": generation});
        if let Some(persona) = body.pointer("/install/persona") {
            assert_eq!(body["agent_id"], reply["agent"]["agent_id"]);
            reply["install"] = json!({"state": "installed", "package": persona["name"], "version": persona["version"]});
        }
        Ok(reply)
    }
}

#[async_trait::async_trait]
impl IdentityRelay for Relay {
    async fn call(&self, method: &str, body: Value) -> Result<Value, RelayFailure> {
        let key = text(&body, "request_key");
        let mut replies = self.replies.lock().unwrap();
        let (sent, reply) = replies
            .entry(key.clone())
            .or_insert_with(|| (body.clone(), self.reply(method, &body, &key)));
        assert_eq!(sent, &body);
        reply.clone().map_err(RelayFailure::Refused)
    }
}

#[tokio::test]
async fn import_relay_rejects_invalid_project_role_shapes() {
    let fixture = Fixture::new();
    for role in ["head", "hiree"] {
        for body in [
            json!({"role": role, "project_id": PROJECT, "workspace_id": "workspace-1", "request_key": "invalid"}),
            json!({"role": role, "request_key": "invalid"}),
        ] {
            let error = fixture
                .relay
                .reply("agent.create", &body, "invalid")
                .unwrap_err();
            assert_eq!(error.code, "invalid_role_shape");
        }
    }
}

pub(super) struct Owner {
    check_conflict: bool,
    reader_ready: bool,
    history_running: bool,
    replies: Cached<OwnerOutcome>,
}

impl Owner {
    pub(super) fn new(check_conflict: bool) -> Self {
        Self {
            check_conflict,
            reader_ready: false,
            history_running: false,
            replies: Mutex::default(),
        }
    }

    pub(super) fn with_updated_reader() -> Self {
        Self {
            reader_ready: true,
            ..Self::new(false)
        }
    }

    pub(super) fn with_running_history() -> Self {
        Self {
            history_running: true,
            ..Self::new(false)
        }
    }

    fn reply(&self, request: &OwnerRequest<'_>) -> OwnerOutcome {
        use OwnerCall::*;
        let mut binding = None;
        let reply = match request.call {
            Knowledge => super::knowledge::project_reply(false),
            Check if self.check_conflict => {
                return OwnerOutcome::Stop {
                    code: "already_imported".into(),
                    detail: json!({"agentId": "agent_old", "sessionRef": "pi:old"}),
                }
            }
            Check => json!({"ok": true, "floor": 42}),
            Prepare
                if !self.reader_ready
                    && request.row.chat.as_ref().is_some_and(|chat| {
                        chat.session == "ses_00000000000000000000000000000002"
                    }) =>
            {
                let reply: Value = serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../test-vectors/thalamus-reader-checks/import-prepare-captured-v1/unsupported.reply.json"))).unwrap();
                return OwnerOutcome::Stop {
                    code: reply["error"]["code"].as_str().unwrap().into(),
                    detail: reply["error"]["detail"].clone(),
                };
            }
            Prepare => {
                json!({"prepared": {"prepare_id": format!("prepared-{}", request.row.row_id),
                "expires_at_ms": NOW + 3_600_000}})
            }
            Install
                if request
                    .row
                    .chat
                    .as_ref()
                    .is_some_and(|chat| chat.session == "changed-source") =>
            {
                return OwnerOutcome::Stop {
                    code: "digest_mismatch".into(),
                    detail: Value::Null,
                };
            }
            Install => {
                let session = if request.row.supervisor_agent_id.is_some() {
                    format!("ses_{}", request.row.row_id)
                } else {
                    "ses_imported".into()
                };
                json!({"session_id_new": session, "session_ref_new": format!("pi:{session}"),
                "harness": "pi", "native_session": "native-pi-session",
                "list": {"served_by": "destination", "id": "fixture-list", "messages": 0, "bytes": 0,
                    "sha256": format!("{:x}", Sha256::digest([]))}, "tag_highest": 42})
            }
            CodeHistory => json!({"done": {"undo_files": 0, "undo_entries": 0, "checkpoints": 0,
                "dropped": {}, "already_done": false}}),
            History => json!({"done": {"view": {"items": []}, "tag_checkpoint": 42}}),
            Compose => {
                let mut next = request.row.binding.clone().unwrap();
                next.plan = json!({"senders": []});
                next.plan_identity = "plan-imported".into();
                binding = Some(next);
                Value::Null
            }
            FirstView => json!({"installed": true}),
            Record | SyncBinding | HostStart | SessionAdopt | RegisterSession => Value::Null,
            call => panic!("unexpected owner call {call:?}"),
        };
        OwnerOutcome::Done { reply, binding }
    }
}

#[async_trait::async_trait]
impl Owners for Owner {
    async fn call(&self, request: OwnerRequest<'_>) -> OwnerOutcome {
        if self.history_running && request.call == OwnerCall::History {
            tokio::time::sleep(Duration::from_millis(5_003)).await;
            return OwnerOutcome::Retry {
                code: "running".into(),
                retry_after: Some(Duration::from_secs(2)),
                progress: None,
            };
        }
        // The fake covers the stable row inputs, not the driver's attempted marks.
        let body = json!({"project": request.project.project_id, "row": request.row.row_id,
            "chat": request.row.chat, "agent": request.row.agent_id});
        let mut replies = self.replies.lock().unwrap();
        let (sent, reply) = replies
            .entry(request.request_key.into())
            .or_insert_with(|| (body.clone(), self.reply(&request)));
        assert_eq!(sent, &body);
        match reply {
            OwnerOutcome::Done { reply, binding } => OwnerOutcome::Done {
                reply: reply.clone(),
                binding: binding.clone(),
            },
            OwnerOutcome::Stop { code, detail } => OwnerOutcome::Stop {
                code: code.clone(),
                detail: detail.clone(),
            },
            OwnerOutcome::Retry { .. } => unreachable!("sample owners never retry internally"),
        }
    }

    async fn discard(&self, _: &str) -> OwnerOutcome {
        OwnerOutcome::Done {
            reply: json!({"discarded": true}),
            binding: None,
        }
    }
}

pub(super) struct RefuseOnce {
    call: OwnerCall,
    code: &'static str,
    pub sends: Mutex<Vec<(String, bool)>>,
    other: Owner,
}

impl RefuseOnce {
    pub(super) fn new(call: OwnerCall, code: &'static str) -> Self {
        Self {
            call,
            code,
            sends: Mutex::default(),
            other: Owner::new(false),
        }
    }
}

#[async_trait::async_trait]
impl Owners for RefuseOnce {
    async fn call(&self, request: OwnerRequest<'_>) -> OwnerOutcome {
        if request.call == self.call {
            let mut sends = self.sends.lock().unwrap();
            sends.push((request.request_key.into(), request.is_resend));
            if sends.len() == 1 {
                return OwnerOutcome::Stop {
                    code: self.code.into(),
                    detail: detail_with_owner_message(
                        Value::Null,
                        Some("Folder is not in a registered project."),
                    ),
                };
            }
        }
        self.other.call(request).await
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.other.discard(prepare_id).await
    }
}

pub(super) struct RetireDuringHostStart {
    owner: Owner,
    relay: Arc<Relay>,
}

impl RetireDuringHostStart {
    pub(super) fn new(relay: Arc<Relay>) -> Self {
        Self {
            owner: Owner::new(false),
            relay,
        }
    }
}

#[async_trait::async_trait]
impl Owners for RetireDuringHostStart {
    async fn call(&self, request: OwnerRequest<'_>) -> OwnerOutcome {
        if request.call == OwnerCall::HostStart {
            // The identity replica can receive a retirement before the runner's
            // successful host-start reply reaches the import driver.
            let mut snapshot = self.relay.snapshot.lock().unwrap();
            snapshot.generation += 1;
            let generation = snapshot.generation;
            let head = snapshot
                .agents
                .iter_mut()
                .find(|row| row.agent_id == HEAD)
                .unwrap();
            head.status = "retired".into();
            head.terminal_at_ms = Some(NOW);
            head.updated_at_ms = NOW;
            head.agent_generation = generation;
            snapshot.claims.retain(|claim| claim.agent_id != HEAD);
            self.relay.deposit(&snapshot);
        }
        self.owner.call(request).await
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.owner.discard(prepare_id).await
    }
}
