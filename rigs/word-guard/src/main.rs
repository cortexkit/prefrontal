//! `word-guard`, a small module to try a plugin's checks with.
//!
//! It refuses every `bash` call whose command holds `rm -rf`, and replaces the
//! word `hunter2` in the text that `bash` returns. Built with the feature
//! `structured`, it does the same in the result's structured data.
//! A command that holds `slow-check` makes it wait ten seconds before it answers,
//! so that somebody can stop it in the middle of a check.
//!
//! Each request is a line in the file that `WORD_GUARD_LOG` names.

use std::{io::Write as _, time::Duration};

use cortexkit_role_step_transform_provider::{
    answer::{HookAnswer, Operation},
    describe::{Major, RoleDescribe},
    hook::{HookCall, Subject},
    ops::{ROLE_DESCRIBE, TRANSFORM_DECLARE, TRANSFORM_HOOK},
    subscription::{Declaration, DeclaredSubscription, Hook, OnUnavailable, Op, Phase},
    PROVIDES,
};
use serde_json::{json, Value};
use subc_client_rs::{async_trait, HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::{
    hooks::{HookEntry, ModuleHooks},
    manifest::{
        CapabilityDeclarations, Concurrency, IdentityScope, ManagementOperation,
        ManagementOperationKind, ModuleManifest, ProviderRole,
    },
};

type Failure = Box<dyn std::error::Error + Send + Sync>;

const ID: &str = "word-guard";
const WORD: &str = "hunter2";
const MASK: &str = "[masked]";
const TOOLS: &[&str] = &["bash"];
const STRUCTURED: bool = cfg!(feature = "structured");

#[tokio::main]
async fn main() -> Result<(), Failure> {
    // Read first: a child process would inherit the unread launch nonce.
    let _ = subc_client_rs::launch_nonce();
    let manifest = manifest()?;
    let asked = std::env::args().nth(1);
    if matches!(asked.as_deref(), Some("--manifest" | "--print-manifest")) {
        println!("{}", json!({"manifest": manifest, "operation_kinds": []}));
        return Ok(());
    }
    if asked.as_deref() == Some("--version") {
        println!("{ID} {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    subc_client_rs::serve(manifest, Guard).await?;
    Ok(())
}

fn manifest() -> Result<ModuleManifest, Failure> {
    let mask = if STRUCTURED {
        HookEntry::post_tool_reading_structured(&["replace", "replace_structured"])?
    } else {
        HookEntry::post_tool(&["replace"])?
    };
    let hooks = ModuleHooks::new(vec![
        HookEntry::pre_tool("validate")?
            .with_tools(TOOLS)?
            .with_on_unavailable("refuse")?,
        mask.with_tools(TOOLS)?.with_on_unavailable("refuse")?,
    ])?;
    let query = |name: &str| ManagementOperation {
        name: name.into(),
        kind: ManagementOperationKind::Query,
        description: None,
    };
    Ok(ModuleManifest::builder(ID, env!("CARGO_PKG_VERSION"))
        .capabilities(Some(CapabilityDeclarations {
            // The service gives a module the calls of a code program only when it
            // says that it tells a program from the agent that runs it. This one
            // treats all callers alike and does nothing in their name.
            provides: vec![
                PROVIDES.into(),
                "call-modes/v1".into(),
                "worker-runs/v1".into(),
            ],
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        }))
        .hooks(Some(hooks))
        .provides(vec![
            // Runners call the checks on a route to the module as a tool provider.
            ProviderRole::ToolProvider {
                tools: Vec::new(),
                identity_scope: vec![IdentityScope::Session],
                concurrency: Concurrency::ModuleManaged,
                emits_push: false,
                sub_supervises: false,
            },
            ProviderRole::ManagementSurface {
                operations: vec![query(ROLE_DESCRIBE), query(TRANSFORM_DECLARE)],
                config_schema: json!({"type": "object"}),
                observability: Vec::new(),
                identity_scope: Vec::new(),
                concurrency: Concurrency::ModuleManaged,
            },
        ])
        .build())
}

struct Guard;

#[async_trait]
impl ModuleHandler for Guard {
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let reply = match request["method"].as_str() {
            Some(ROLE_DESCRIBE) => serde_json::to_value(describe()),
            Some(TRANSFORM_DECLARE) => serde_json::to_value(declare()),
            Some(TRANSFORM_HOOK) => {
                if request["params"].to_string().contains("slow-check") {
                    log(&json!({"at": "waits ten seconds", "request": request}));
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
                match serde_json::from_value::<HookCall>(request["params"].clone()) {
                    Ok(call) => serde_json::to_value(answer(call.subject)),
                    Err(error) => return refuse("invalid_request", &error.to_string()),
                }
            }
            other => return refuse("unknown_method", &format!("no method {other:?}")),
        };
        match reply {
            Ok(reply) => {
                log(&json!({"at": "answered", "request": request, "reply": reply}));
                HandlerOutcome::Response(reply.to_string().into_bytes())
            }
            Err(error) => refuse("internal", &error.to_string()),
        }
    }
}

fn refuse(code: &str, message: &str) -> HandlerOutcome {
    log(&json!({"at": "refused", "code": code, "message": message}));
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

fn describe() -> RoleDescribe {
    let ops = [ROLE_DESCRIBE, TRANSFORM_DECLARE, TRANSFORM_HOOK];
    let major = Major::new(PROVIDES, ops.map(str::to_owned).to_vec(), "alpha");
    RoleDescribe::new(vec![major], env!("CARGO_PKG_VERSION"))
}

fn declare() -> Declaration {
    let common = |subscription: DeclaredSubscription| {
        subscription
            .with_tools(TOOLS.iter().map(|&tool| tool.to_owned()).collect())
            .with_on_unavailable(OnUnavailable::Refuse)
    };
    let mask = if STRUCTURED {
        let ops = vec![Op::Replace, Op::ReplaceStructured];
        DeclaredSubscription::new(Hook::PostTool, ops, 15_000).with_reads_structured()
    } else {
        DeclaredSubscription::new(Hook::PostTool, vec![Op::Replace], 15_000)
    };
    Declaration::new(vec![
        common(
            DeclaredSubscription::new(Hook::PreTool, Vec::new(), 15_000)
                .with_phase(Phase::Validate),
        ),
        common(mask),
    ])
}

fn answer(subject: Subject) -> HookAnswer {
    match subject {
        Subject::PreTool { input, .. } if input.to_string().contains("rm -rf") => {
            HookAnswer::Deny {
                text: "word-guard: `rm -rf` isn't allowed here. Delete single files by name."
                    .into(),
            }
        }
        Subject::PostTool {
            blocks, structured, ..
        } => {
            let mut ops: Vec<Operation> = (0..)
                .zip(&blocks)
                .filter(|(_, text)| text.contains(WORD))
                .map(|(block, text)| Operation::Replace {
                    block,
                    value: text.replace(WORD, MASK),
                    note: None,
                })
                .collect();
            if let Some(data) = structured {
                let text = Value::Object(data).to_string();
                if text.contains(WORD) {
                    ops.push(Operation::ReplaceStructured {
                        value: serde_json::from_str(&text.replace(WORD, MASK)).ok(),
                        note: None,
                    });
                }
            }
            if ops.is_empty() {
                HookAnswer::Pass
            } else {
                HookAnswer::Ops { ops }
            }
        }
        _ => HookAnswer::Pass,
    }
}

fn log(line: &Value) {
    let Some(path) = std::env::var_os("WORD_GUARD_LOG") else {
        return;
    };
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path);
    if let Ok(mut file) = file {
        let _ = file.write_all(format!("{line}\n").as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn post(text: &str, data: Value) -> Subject {
        Subject::post_tool("step", "bash", "call", vec![text.into()], false)
            .with_structured(data.as_object().cloned(), false)
    }

    #[test]
    fn the_declaration_keeps_the_contract_and_the_manifest() {
        assert!(declare().check().is_empty());
        let manifest = serde_json::to_value(manifest().unwrap()).unwrap();
        let declared = serde_json::to_value(declare()).unwrap();
        let entries = manifest["hooks"].as_array().unwrap();
        let subscriptions = declared["subscriptions"].as_array().unwrap();
        assert_eq!(entries.len(), subscriptions.len());
        for (entry, subscription) in entries.iter().zip(subscriptions) {
            for member in [
                "hook",
                "phase",
                "tools",
                "on_unavailable",
                "reads_structured",
            ] {
                assert_eq!(entry.get(member), subscription.get(member), "{member}");
            }
        }
    }

    #[test]
    fn it_masks_the_text_and_the_data_and_nothing_else() {
        let masked = answer(post("a hunter2 b", json!({"output": "hunter2"})));
        let masked = serde_json::to_value(masked).unwrap();
        assert!(!masked.to_string().contains(WORD), "{masked}");
        assert_eq!(masked["ops"].as_array().unwrap().len(), 2);
        assert!(matches!(answer(post("fine", json!({}))), HookAnswer::Pass));
    }
}
