use std::collections::HashSet;

use prefrontal_base::import_run::{OwnerCall, OwnerRequest};
use prefrontal_core_store::import_run::ImportChat;
use serde::Serialize;
use serde_json::{json, Value};

use super::wire::{move_list, text, Result, WireError};
use super::{binding, pick, prior, still_running, Clients, BROCA, MAGIC_CONTEXT, THALAMUS};

impl Clients {
    pub(super) async fn list_sources(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        let session = &pick(req)?.chat.session;
        let mut pages = OmpListing::default();
        loop {
            // Ask Model Runner for this one chat. Pages are still walked to
            // their end, so a second chat with the same id is caught.
            let mut params = json!({"harness": "omp", "session": session});
            if let Some(after) = &pages.after {
                params["after"] = json!(after);
            }
            match self.management(BROCA, "import.list_sources", params).await {
                Ok(page) => {
                    if let Some(source) = pages.push(page, session)? {
                        return Ok(source);
                    }
                }
                Err(WireError::Refusal { code, detail })
                    if code != "busy" && code != "invalid_params" =>
                {
                    // This operation is not served for Prefrontal on older Model Runners.
                    return Err(WireError::Refusal {
                        code: "owner_unavailable".into(),
                        detail,
                    });
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(super) async fn install(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        if binding(req)?.runner_module == BROCA {
            let params = omp_import_params(
                req.request_key,
                prior(req, OwnerCall::ListSources)?,
                &pick(req)?.chat.session,
                &prior(req, OwnerCall::Check)?["floor"],
                &binding(req)?.model,
            );
            let reply = self.bound(req, "session.import", params).await?;
            move_list(&reply["list"])?;
            Ok(reply)
        } else {
            let (op, params) = thalamus_import_request(req)?;
            let reply = self.management(THALAMUS, op, params).await?;
            decode_thalamus_install(reply, &binding(req)?.harness)
        }
    }

    pub(super) async fn prepare(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        let (op, params) = thalamus_import_request(req)?;
        let reply = self.management(THALAMUS, op, params).await?;
        decode_thalamus_prepare(reply)
    }

    pub(super) async fn discard_preparation(&self, prepare_id: &str) -> Result<Value> {
        let reply = self
            .management(
                THALAMUS,
                "import.discard",
                json!({"prepare_id": prepare_id}),
            )
            .await?;
        decode_thalamus_discard(reply)
    }

    pub(super) async fn install_view(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        let (op, params) = install_view_request(req)?;
        if binding(req)?.runner_module == BROCA {
            let reply = self.bound(req, op, params).await?;
            reply["version"].as_u64().ok_or(WireError::InvalidReply)?;
            text(&reply["checksum"])?;
            Ok(reply)
        } else {
            let reply = self.management(THALAMUS, op, params).await?;
            if reply["installed"] != true {
                return Err(WireError::InvalidReply);
            }
            Ok(reply)
        }
    }
}

#[derive(Serialize)]
struct ThalamusPrepareParams<'a> {
    request_key: &'a str,
    import_id: &'a str,
    source: &'a ImportChat,
    tag_floor: &'a Value,
}

#[derive(Serialize)]
struct ThalamusInstallParams<'a> {
    #[serde(flatten)]
    source_params: ThalamusPrepareParams<'a>,
    prepare_id: &'a str,
}

pub(super) fn thalamus_import_request(req: &OwnerRequest<'_>) -> Result<(&'static str, Value)> {
    let source_params = ThalamusPrepareParams {
        request_key: req.request_key,
        import_id: &req.row.import_id,
        source: &pick(req)?.chat,
        tag_floor: &prior(req, OwnerCall::Check)?["floor"],
    };
    match req.call {
        OwnerCall::Prepare => Ok(("import.prepare", json!(source_params))),
        OwnerCall::Install => {
            let prepared = &prior(req, OwnerCall::Prepare)?["prepared"];
            let params = ThalamusInstallParams {
                source_params,
                prepare_id: text(&prepared["prepare_id"])?,
            };
            Ok(("import.install", json!(params)))
        }
        _ => unreachable!("not a Thalamus import request"),
    }
}

pub(super) fn install_view_request(req: &OwnerRequest<'_>) -> Result<(&'static str, Value)> {
    let history = &prior(req, OwnerCall::History)?["done"];
    if binding(req)?.runner_module == BROCA {
        return Ok((
            "session.install_view",
            json!({"view": history["view"], "tag_checkpoint": history["tag_checkpoint"]}),
        ));
    }
    let installed = prior(req, OwnerCall::Install)?;
    let highest = installed["tag_highest"]
        .as_u64()
        .ok_or(WireError::MissingCheckpoint("tag_highest"))?;
    let session_id = text(&installed["session_id_new"])
        .map_err(|_| WireError::MissingCheckpoint("session_id_new"))?;
    Ok((
        "import.install_view",
        json!({
            "view": history["view"],
            "tag_checkpoint": highest,
            "request_key": req.request_key,
            "session_id_new": session_id,
        }),
    ))
}

fn decode_thalamus_prepare(reply: Value) -> Result<Value> {
    // A chat of OpenCode 1 is converted first, which can take minutes.
    if reply["state"] == "running" {
        return Err(still_running(&reply));
    }
    let prepared = &reply["prepared"];
    text(&prepared["prepare_id"])?;
    prepared["expires_at_ms"]
        .as_i64()
        .filter(|ms| *ms > 0)
        .ok_or(WireError::InvalidReply)?;
    Ok(reply)
}

fn decode_thalamus_discard(reply: Value) -> Result<Value> {
    reply["discarded"]
        .as_bool()
        .ok_or(WireError::InvalidReply)?;
    Ok(reply)
}

pub(super) fn decode_thalamus_install(mut reply: Value, harness: &str) -> Result<Value> {
    // Lift session_id_new out of the envelope so the journal binds to the
    // daemon route's session name, not Pi's native_session journal header id.
    let installed = reply["installed"].take();
    text(&installed["session_id_new"])?;
    text(&installed["session_ref_new"])?;
    text(&installed["native_session"])?;
    move_list(&installed["list"])?;
    if installed["harness"] != harness || installed["list"]["served_by"] != "destination" {
        return Err(WireError::InvalidReply);
    }
    Ok(installed)
}

fn omp_import_params(
    import_id: &str,
    source: &Value,
    session: &str,
    floor: &Value,
    model: &Value,
) -> Value {
    // The list is laid out for the model; its service tier plays no part in that.
    let mut model = model.clone();
    if let Some(members) = model.as_object_mut() {
        members.remove("service_tier");
    }
    json!({
        "import_id": import_id,
        "source": source,
        "origin": {
            "kind": "import",
            "source_ref": format!("omp:{session}"),
        },
        "tag_floor": floor,
        // Bound the unused inline mapping. The sealed list covers every message.
        "moves_from": 0,
        "move_list": {
            "reader": MAGIC_CONTEXT,
            "preset": super::BROCA_MOVE_LIST_PRESET,
            "model": model,
        },
    })
}

#[derive(Default)]
struct OmpListing {
    matches: Vec<Value>,
    seen_cursors: HashSet<String>,
    after: Option<String>,
}

impl OmpListing {
    fn push(&mut self, page: Value, session: &str) -> Result<Option<Value>> {
        let chats = page["chats"].as_array().ok_or(WireError::InvalidReply)?;
        for chat in chats {
            // A journal with an unreadable header lists with a null session.
            // It can't be the chat we're looking for.
            if chat["session"].is_null() {
                continue;
            }
            if text(&chat["session"])? == session && self.matches.len() < 2 {
                self.matches.push(chat.clone());
            }
        }
        if !page["next_after"].is_null() {
            let after = text(&page["next_after"])?;
            if !self.seen_cursors.insert(after.into()) {
                return Err(WireError::InvalidReply);
            }
            self.after = Some(after.into());
            return Ok(None);
        }
        self.after = None;
        match self.matches.as_slice() {
            [] => Err(WireError::refusal("not_found")),
            [chat] => match chat["supported"].as_bool() {
                Some(true) => Ok(Some(json!({
                    "harness": "omp",
                    "path": text(&chat["path"])?,
                    "session": session,
                    "sha256": text(&chat["sha256"])?,
                }))),
                Some(false) => Err(WireError::Refusal {
                    code: "unsupported".into(),
                    detail: chat["unsupported"].clone(),
                }),
                None => Err(WireError::InvalidReply),
            },
            _ => Err(WireError::refusal("source_ambiguous")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::import_run::OwnerOutcome;

    fn prepare_capture(file: &str) -> Value {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/thalamus-reader-checks/import-prepare-captured-v1");
        serde_json::from_slice(&std::fs::read(root.join(file)).unwrap()).unwrap()
    }

    #[test]
    fn prepare_v1_dispatcher_replies_preserve_preparation_and_install_ids() {
        let prepare = prepare_capture("prepare.reply.json");
        let prepared =
            decode_thalamus_prepare(super::super::wire::decode(prepare).unwrap()).unwrap();
        let install_request = prepare_capture("install.request.json");
        assert_eq!(
            prepared["prepared"]["prepare_id"],
            install_request["params"]["prepare_id"]
        );
        assert_eq!(prepared["prepared"]["expires_at_ms"], 1_797_526_800_000_i64);
        for invalid in [
            json!({"prepared": {"prepare_id":""}}),
            json!({"prepared":{"prepare_id":"ok"}}),
        ] {
            assert!(matches!(
                decode_thalamus_prepare(invalid),
                Err(WireError::InvalidReply)
            ));
        }
        for progress in [
            Value::Null,
            json!({"done": 120, "total": 900}),
            // Nonsense counts from the converter still mean running, not a failed call.
            json!({"done": 950, "total": 900}),
            json!({"done": "many", "total": -1}),
        ] {
            let running = json!({"state": "running", "retry_after_ms": 2000, "progress": progress});
            let Err(wire_error) = decode_thalamus_prepare(running) else {
                panic!("running reply must not decode as a finished preparation");
            };
            let OwnerOutcome::Retry {
                code,
                retry_after,
                progress: carried,
            } = wire_error.outcome()
            else {
                panic!("running reply must become a retry outcome");
            };
            assert_eq!(code, "running");
            assert_eq!(retry_after, Some(std::time::Duration::from_secs(2)));
            assert_eq!(carried.as_ref(), Some(&progress));
        }
        assert!(matches!(
            decode_thalamus_prepare(json!({"state": "running"})),
            Err(WireError::InvalidReply)
        ));
        let install = prepare_capture("install.reply.json");
        let expected = install["result"]["installed"]["session_id_new"].clone();
        let installed =
            decode_thalamus_install(super::super::wire::decode(install).unwrap(), "pi").unwrap();
        assert_eq!(installed["session_id_new"], expected);
    }

    #[test]
    fn prepare_v1_dispatcher_refusals_and_discard_ownership_decode() {
        let outcome = |file| {
            super::super::wire::decode(prepare_capture(file))
                .unwrap_err()
                .outcome()
        };
        assert!(
            matches!(outcome("busy.reply.json"), OwnerOutcome::Retry { code, .. } if code == "busy")
        );
        assert!(
            matches!(outcome("unsupported.reply.json"), OwnerOutcome::Stop { code, detail }
            if code == "unsupported" && detail == json!({"code":"unproven_version", "entry":null,
                "owner_message":"the source chat cannot be imported"}))
        );
        for (file, expected) in [
            ("mismatch.reply.json", "prepare_mismatch"),
            ("expired.reply.json", "prepare_gone"),
            ("discarded.reply.json", "prepare_gone"),
            ("null-prepare-id.reply.json", "invalid_params"),
        ] {
            assert!(matches!(outcome(file), OwnerOutcome::Stop { code, .. } if code == expected));
        }
        for (file, discarded) in [
            ("discard.reply.json", true),
            ("discard-installed.reply.json", false),
        ] {
            let reply = super::super::wire::decode(prepare_capture(file)).unwrap();
            assert_eq!(
                decode_thalamus_discard(reply).unwrap()["discarded"],
                discarded
            );
        }
    }

    #[test]
    fn converted_v2_listing_wire_envelope_preserves_supported_sessions() {
        let reply: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/thalamus-reader-checks/import-converted-v2/opencode2-list-sources.reply.json"
        )))
        .unwrap();
        let decoded = super::super::wire::decode(reply).unwrap();
        let sessions = decoded["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 2);
        assert!(sessions.iter().all(|session| session["supported"] == true));
        assert_eq!(
            sessions[1]["session"],
            "ses_00000000000000000000000000000002"
        );
    }

    #[test]
    fn omp_uses_the_persisted_listing_and_row_key_without_a_source_map() {
        let sha256 = "0123456789abcdef".repeat(4);
        let source = OmpListing::default()
            .push(
                json!({"chats": [{
                    "session": "old-id",
                    "path": "/fixtures/chat.jsonl",
                    "sha256": sha256,
                    "supported": true,
                    "unknown_listing_member": 42,
                }]}),
                "old-id",
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            omp_import_params(
                "import:run:row:install:2",
                &source,
                "old-id",
                &json!(17),
                &json!({"provider":"p", "model":"m", "variant":"v", "service_tier":"priority"}),
            ),
            json!({
                "import_id": "import:run:row:install:2",
                "source": {"harness":"omp", "path":"/fixtures/chat.jsonl", "session":"old-id", "sha256":sha256},
                "origin": {"kind":"import", "source_ref":"omp:old-id"},
                "tag_floor": 17,
                "moves_from": 0,
                "move_list": {"reader":"magic-context", "preset":"head", "model":{"provider":"p", "model":"m", "variant":"v"}},
            })
        );
    }

    #[test]
    fn omp_checks_all_listing_pages_before_accepting_a_match() {
        let mut pages = OmpListing::default();
        assert_eq!(
            pages
                .push(
                    json!({"chats":[{"session":"dupe", "supported":true}], "next_after":"page-2"}),
                    "dupe"
                )
                .unwrap(),
            None
        );
        assert_eq!(pages.after.as_deref(), Some("page-2"));
        assert!(
            matches!(pages.push(json!({"chats":[{"session":"dupe", "supported":false}]}), "dupe"), Err(WireError::Refusal { code, .. }) if code == "source_ambiguous")
        );
    }

    #[test]
    fn omp_listing_samples_decode_and_skip_a_header_invalid_row() {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/import_run/omp_samples/import-list-sources-omp-v1/"
        );
        let page = |name: &str| -> Value {
            let body: Value =
                serde_json::from_slice(&std::fs::read(format!("{dir}{name}")).unwrap()).unwrap();
            body["result"].clone()
        };
        let mut pages = OmpListing::default();
        let session = "00000000-0000-4000-8000-000000000066";
        assert_eq!(
            pages.push(page("page-01.reply.json"), session).unwrap(),
            None
        );
        let source = pages
            .push(page("page-02.reply.json"), session)
            .unwrap()
            .unwrap();
        assert_eq!(source["session"], session);
        assert_eq!(source["harness"], "omp");
    }

    #[test]
    fn omp_import_matches_the_recorded_request_and_its_replies_decode() {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/import_run/omp_samples/import-omp-v1/"
        );
        let read = |name: &str| -> Value {
            serde_json::from_slice(&std::fs::read(format!("{dir}{name}")).unwrap()).unwrap()
        };
        let mut recorded = read("omp.import.request.json")["params"].clone();
        recorded["moves_from"] = json!(0);
        let ours = omp_import_params(
            recorded["import_id"].as_str().unwrap(),
            &recorded["source"],
            "synthetic-fixture",
            &recorded["tag_floor"],
            &recorded["move_list"]["model"],
        );
        assert_eq!(ours, recorded);
        let reply = super::super::wire::decode(read("omp.import.reply.json")).unwrap();
        move_list(&reply["list"]).unwrap();
        for (name, code) in [
            ("blob-missing.reply.json", "blob_missing"),
            ("outside-agent.reply.json", "import_path_refused"),
            ("unknown-block.reply.json", "unknown_block"),
        ] {
            assert!(matches!(
                super::super::wire::decode(read(name)),
                Err(WireError::Refusal { code: got, .. }) if got == code
            ));
        }
    }

    #[test]
    fn pi_install_uses_route_session_not_the_plugin_native_id() {
        let result = decode_thalamus_install(json!({"installed": {
            "harness":"pi",
            "session_id_new":"ses_0123abcd",
            "session_ref_new":"pi:ses_0123abcd",
            "native_session":"0123-abcd",
            "list":{"served_by":"destination", "id":"sealed", "messages":0, "bytes":0, "sha256":"b".repeat(64)},
        }}), "pi").unwrap();
        assert_eq!(result["session_id_new"], "ses_0123abcd");
        assert_eq!(result["native_session"], "0123-abcd");
    }

    /// Thalamus 0.1.1 gives a chat whose copy was deleted a new destination, and reads a
    /// chat that went on in OpenCode 1 from there.
    #[test]
    fn recorded_thalamus_installs_name_the_chat_to_start() {
        let install = |harness: &str, bytes: &[u8]| {
            let reply = super::super::wire::decode(serde_json::from_slice(bytes).unwrap()).unwrap();
            decode_thalamus_install(reply, harness).unwrap()
        };
        macro_rules! sample {
            ($path:literal) => {
                include_bytes!(concat!("../../../../test-vectors/", $path))
            };
        }
        let first = install(
            "pi",
            sample!("thalamus-import-samples-v2.4/first-install.reply.json"),
        );
        let second = install(
            "pi",
            sample!("thalamus-import-samples-v2.4/second-install.reply.json"),
        );
        assert_eq!(first["native_session"], second["native_session"]);
        for member in ["session_id_new", "session_ref_new"] {
            assert_ne!(first[member], second[member], "{member}");
        }
        for (bytes, messages) in [
            (
                sample!("thalamus-import-opencode1-v4/not-converted-install.reply.json").as_slice(),
                4,
            ),
            (
                sample!("thalamus-import-opencode1-v4/went-on-install.reply.json").as_slice(),
                6,
            ),
        ] {
            let chat = install("opencode2", bytes);
            assert_eq!(chat["session_id_new"], chat["native_session"]);
            assert_eq!(chat["list"]["messages"], messages);
        }
    }
}
