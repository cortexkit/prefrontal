//! `page.bundle {artifact}`: a page the person opens from their artifact list.
//!
//! The entry is always the sealed artifact's own bytes. When the artifact was
//! published from a file that is still there with the same bytes, the files
//! next to it are collected exactly as for the path form, through the owning
//! agent's session and the provider serving its file tools. Otherwise the page
//! is sealed alone and every relative reference it makes is listed as left out,
//! with a reason saying why nothing next to it could be read.

use super::*;
use prefrontal_core_store::agent_registry::ResidenceState;
use std::path::Path;

/// The artifact has no recorded source file, or that file can no longer be read.
pub(super) const SOURCE_MISSING: &str = "source_missing";
/// The file at the artifact's source path no longer holds the artifact's bytes.
pub(super) const SOURCE_CHANGED: &str = "source_changed";
/// The owning agent has no live session, or no provider can read its files.
pub(super) const SOURCE_UNAVAILABLE: &str = "source_unavailable";
// The apps word these reasons beside each omitted reference;
// test-vectors/artifacts-list-v1/README.md says what each one means.

/// What the serving route says when someone other than the person asks for
/// this form.
pub const OPERATOR_ONLY: &str =
    "page.bundle of a listed artifact answers only the person's own apps";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ArtifactRequestParams {
    pub(super) artifact: String,
}

fn artifact_refusal(code: &str, artifact: &str, message: impl Into<String>) -> ErrorBody {
    refusal_with(
        code,
        format!("{OP}: {}", message.into()),
        json!({"artifact": artifact}),
    )
}

/// The owner's live session as the path form would name it: its residence's
/// harness and session, resolved back to the same agent.
pub(super) fn owner_session(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<Option<(String, String, Session)>, ErrorBody> {
    let Some(row) = store.get_agent_row(agent_id).map_err(store_error)? else {
        return Ok(None);
    };
    let Some(residence) = row
        .residence
        .filter(|residence| row.terminal.is_none() && residence.state == ResidenceState::Live)
    else {
        return Ok(None);
    };
    let address: Value = serde_json::from_str(&residence.address_json).unwrap_or_default();
    let Some(session) = address["session"]
        .as_str()
        .or_else(|| address["lineage"].as_str())
        .map(str::to_owned)
    else {
        return Ok(None);
    };
    let harness = residence.harness.as_str().to_string();
    Ok(match resolve_session(store, &harness, &session) {
        Ok(resolved) if resolved.agent_id == agent_id => Some((harness, session, resolved)),
        _ => None,
    })
}

/// The entry's name in the manifest: the source file's name, else the name
/// the artifact's title ends in, else the artifact id.
fn entry_name(record: &prefrontal_core_store::ArtifactRecord) -> String {
    let name = record
        .source_path
        .as_deref()
        .and_then(|path| Path::new(path).file_name()?.to_str())
        .unwrap_or_else(|| attachment_file_name(&record.title));
    if name.trim().is_empty() {
        record.artifact_id.clone()
    } else {
        name.to_string()
    }
}

/// Seal or reuse the bundle of an artifact from the person's artifact list.
pub(super) async fn build_artifact(
    store: &AlfonsoCoreStore,
    port: &dyn PageProviderPort,
    request: ArtifactRequestParams,
    now_ms: i64,
) -> Result<Value, ErrorBody> {
    let id = request.artifact.trim();
    if !prefrontal_core_store::artifact::valid_artifact_id(id) {
        return Err(refusal(
            "invalid_request",
            format!("{OP}: artifact must be an artifact id"),
        ));
    }
    let record = store
        .artifact(id)
        .map_err(store_error)?
        .ok_or_else(|| artifact_refusal("artifact_not_found", id, format!("no artifact {id}")))?;
    if !is_html(&record.mime) {
        return Err(artifact_refusal(
            "entry_not_html",
            id,
            format!("artifact {id} is {}, not text/html", record.mime),
        ));
    }
    let size = recorded_size(record.byte_count);
    let entry_limit = limits()["entry_max_bytes"].as_u64().expect("entry limit");
    if size > entry_limit {
        return Err(artifact_refusal(
            "entry_too_large",
            id,
            format!("artifact {id} is {size} bytes; the limit is {entry_limit}"),
        ));
    }
    let bytes = crate::artifacts_v2::read_core_file(store, id)
        .map_err(|error| artifact_refusal(error.code, id, error.message))?;
    let entry = CollectedFile {
        path: entry_name(&record),
        size: bytes.len() as u64,
        sha256: format!("{:x}", Sha256::digest(&bytes)),
        mime: record.mime.clone(),
    };
    let owner = owner_session(store, &record.owner_agent_id)?;
    // A bundle is keyed by a session; an owner without one keys it by the
    // owner itself so a repeat request still finds it.
    let key = match &owner {
        Some((harness, session, _)) => EntryKey {
            harness: harness.clone(),
            session: session.clone(),
            entry: format!("artifact:{id}"),
        },
        None => EntryKey {
            harness: "core".into(),
            session: record.owner_agent_id.clone(),
            entry: format!("artifact:{id}"),
        },
    };
    let reason = match (record.source_path.as_deref(), &owner) {
        (None, _) => SOURCE_MISSING,
        (Some(_), None) => SOURCE_UNAVAILABLE,
        (Some(path), Some((_, _, session))) => {
            let source = Source {
                store,
                port,
                key: &key,
                session,
                path,
                entry: &entry,
                bytes: &bytes,
            };
            match source.seal(now_ms).await? {
                Ok(reply) => return Ok(reply),
                Err(reason) => reason,
            }
        }
    };
    let mut omitted = Vec::new();
    let mut seen = BTreeSet::new();
    for reference in html_references(&bytes) {
        let Some(path) = relative_reference(&reference) else {
            continue;
        };
        if path != entry.path && seen.insert(reference.clone()) {
            omitted.push(Omitted {
                path: reference,
                reason: reason.to_string(),
            });
        }
    }
    let page = Page {
        entry: entry.path.clone(),
        files: vec![(entry, bytes)],
        omitted,
        agent_id: record.owner_agent_id.clone(),
        harness: key.harness.clone(),
        session: key.session.clone(),
        plan: owner.and_then(|(_, _, session)| session.plan),
    };
    let mut created = Vec::new();
    let (bundle, reused) = seal_page(store, &key, &page, now_ms, &mut created)?;
    Ok(page.reply(&bundle, reused))
}

/// The artifact's source file, read through its owner's session.
struct Source<'a> {
    store: &'a AlfonsoCoreStore,
    port: &'a dyn PageProviderPort,
    key: &'a EntryKey,
    session: &'a Session,
    path: &'a str,
    entry: &'a CollectedFile,
    bytes: &'a [u8],
}

impl Source<'_> {
    /// The bundle of the entry and the files collected next to its source,
    /// or the reason none could be collected. A refusal that says nothing
    /// about the source file (the provider is busy or unreachable) is
    /// returned as it is, as the path form returns it.
    async fn seal(&self, now_ms: i64) -> Result<Result<Value, &'static str>, ErrorBody> {
        let modules = self.port.catalog().await.map_err(|error| {
            refusal(
                "provider_unreachable",
                format!("the daemon catalog could not be read: {error}"),
            )
        })?;
        let Ok(provider) = choose_provider(&modules, self.session.plan.as_ref()) else {
            return Ok(Err(SOURCE_UNAVAILABLE));
        };
        let call = Call {
            port: self.port,
            provider: &provider,
            harness: &self.key.harness,
            session: &self.key.session,
        };
        let reply = call
            .send(
                OP_COLLECT,
                json!({"harness": self.key.harness, "session": self.key.session,
                       "entry": self.path, "limits": limits()}),
            )
            .await;
        let collected = match json_reply(OP_COLLECT, reply) {
            Ok(collected) => collected,
            Err(error) => {
                return match error.code.as_str() {
                    "entry_unreadable" => Ok(Err(SOURCE_MISSING)),
                    "entry_not_html" | "entry_too_large" => Ok(Err(SOURCE_CHANGED)),
                    "session_not_bound" | "session_route_ambiguous" => Ok(Err(SOURCE_UNAVAILABLE)),
                    _ => Err(error),
                }
            }
        };
        let snapshot = collected["snapshot"].as_str().map(str::to_owned);
        let outcome = match serde_json::from_value::<Collected>(collected) {
            Ok(collected) => self.seal_collected(&call, &collected, now_ms).await,
            Err(error) => Err(refusal_with(
                "collect_mismatch",
                format!("{OP_COLLECT} answered with an unreadable reply: {error}"),
                json!({"path": self.path, "reason": "reply_unreadable"}),
            )),
        };
        // Release on every path once collect succeeded, including failures.
        if let Some(snapshot) = snapshot {
            call.release(&snapshot).await;
        }
        outcome
    }

    async fn seal_collected(
        &self,
        call: &Call<'_>,
        collected: &Collected,
        now_ms: i64,
    ) -> Result<Result<Value, &'static str>, ErrorBody> {
        check_collected(collected)?;
        let source = collected
            .files
            .iter()
            .find(|file| file.path == collected.entry)
            .expect("check_collected lists the entry");
        if source.sha256 != self.entry.sha256 || source.size != self.entry.size {
            return Ok(Err(SOURCE_CHANGED));
        }
        // An unchanged page reuses its bundle without reading anything.
        if let Some(existing) = self
            .store
            .page_bundle_reuse(
                &self.key.harness,
                &self.key.session,
                &self.key.entry,
                &file_set_digest(collected),
                now_ms,
            )
            .map_err(store_error)?
        {
            return Ok(Ok(json!({
                "bundle": existing,
                "reused": true,
                "entry": collected.entry,
                "files": collected.files.len(),
                "bytes": collected.files.iter().map(|file| file.size).sum::<u64>(),
                "omitted": collected.omitted.iter()
                    .map(|item| json!({"path": item.path, "reason": item.reason}))
                    .collect::<Vec<_>>(),
            })));
        }
        let mut contents = Vec::with_capacity(collected.files.len());
        for file in &collected.files {
            if file.path == collected.entry {
                // Always the sealed bytes, which the collected file matches.
                contents.push(self.bytes.to_vec());
            } else {
                contents.push(call.read_file(&collected.snapshot, file).await?);
            }
        }
        let page = Page {
            entry: collected.entry.clone(),
            files: collected.files.iter().cloned().zip(contents).collect(),
            omitted: collected.omitted.clone(),
            agent_id: self.session.agent_id.clone(),
            harness: self.key.harness.clone(),
            session: self.key.session.clone(),
            plan: self.session.plan.clone(),
        };
        let mut created = Vec::new();
        let (bundle, reused) = seal_page(self.store, self.key, &page, now_ms, &mut created)?;
        Ok(Ok(page.reply(&bundle, reused)))
    }
}
