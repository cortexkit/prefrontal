use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use prefrontal_base::llm_runner_consumer::{
    session_pictures::{upload_content, PictureSession},
    RecordedScope,
};
use prefrontal_core::evidence::types::ImageIncludeEvidence;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::consult::evidence_images::frozen_picture_mime;

use super::*;

const MAX_PICTURES: usize = 8;
// BROCA admits at most 32 MiB per image, even though its upload store accepts 64 MiB.
const MAX_PICTURE_BYTES: u64 = 32 * 1024 * 1024;
const CHUNK_BYTES: usize = 64 * 1024;

/// Kept on the attempt before opening a chat or creating any staging entries.
/// The attempt already freezes the session and send identity and evidence watermark.
#[derive(Deserialize, Serialize)]
struct PictureDelivery {
    revision: i64,
    scope: RecordedScope,
    plan: Value,
    retention_policy: Value,
    opened: bool,
    abandoned: bool,
    uploads: BTreeMap<String, Upload>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Upload {
    Begun(String),
    Committed(String),
    PathOnly,
}

impl PictureDelivery {
    fn save(
        &mut self,
        store: &AlfonsoCoreStore,
        attempt: &LlmAttemptRecord,
    ) -> Result<(), LlmRunnerConsumerError> {
        let revision = (self.revision > 0).then_some(self.revision);
        self.revision += 1;
        let applied = store
            .record_prepared_attempt_pictures(
                attempt,
                revision,
                &serde_json::to_string(self).map_err(LlmRunnerConsumerError::Json)?,
            )
            .map_err(picture_error)?;
        if !applied {
            return Err(picture_error("picture delivery lost its prepared attempt"));
        }
        Ok(())
    }
}

fn picture_error(error: impl std::fmt::Display) -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Message(error.to_string())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PictureRefusal {
    PathOnly,
    UnknownSession,
}

fn refusal(error: &LlmRunnerConsumerError) -> Option<PictureRefusal> {
    let LlmRunnerConsumerError::Module { code, .. } = error else {
        return None;
    };
    match code.as_str() {
        "upload_size_mismatch" | "media_unsupported" => Some(PictureRefusal::PathOnly),
        "unknown_session" => Some(PictureRefusal::UnknownSession),
        _ => None,
    }
}

fn eligible_pictures(
    pictures: &[ImageIncludeEvidence],
) -> impl Iterator<Item = (&ImageIncludeEvidence, &'static str)> {
    pictures
        .iter()
        .filter_map(|image| {
            if image.bytes == 0 || image.bytes > MAX_PICTURE_BYTES {
                return None;
            }
            Some((image, frozen_picture_mime(image)?))
        })
        .take(MAX_PICTURES)
}

fn checked_bytes(image: &ImageIncludeEvidence) -> Result<Vec<u8>, LlmRunnerConsumerError> {
    let bytes = STANDARD
        .decode(&image.base64_bytes)
        .map_err(picture_error)?;
    if bytes.len() as u64 != image.bytes || format!("{:x}", Sha256::digest(&bytes)) != image.sha256
    {
        return Err(picture_error(format!(
            "frozen picture bytes do not match {}",
            image.path
        )));
    }
    Ok(bytes)
}

fn render_pictures(
    mut send: Value,
    pictures: &[ImageIncludeEvidence],
    progress: Option<&PictureDelivery>,
) -> String {
    let mut prompt = send["prompt"].as_str().unwrap_or_default().to_owned();
    let mut content = send["content"].as_array().cloned().unwrap_or_default();
    for image in pictures {
        let legacy = crate::consult::evidence_images::legacy_picture_note(&image.path, image.bytes);
        prompt = prompt.replace(&format!("\n\n{legacy}"), "");
        let upload = progress
            .filter(|progress| !progress.abandoned)
            .and_then(|progress| progress.uploads.get(&image.path));
        let label = match upload {
            Some(Upload::Committed(id)) => {
                content.push(upload_content(id));
                "attached"
            }
            _ => "not attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it.",
        };
        prompt.push_str(&format!(
            "\n\nPicture {:?} ({} bytes): {label}",
            image.path, image.bytes
        ));
    }
    send["prompt"] = json!(prompt);
    if progress.is_some_and(|progress| progress.opened) {
        // The adopted session already holds this exact plan.
        send.as_object_mut().unwrap().remove("plan");
    }
    if !content.is_empty() {
        send["content"] = json!(content);
    }
    send.to_string()
}

pub(super) struct PictureSend {
    pub payload: String,
    pub unscoped: bool,
}

impl PictureSend {
    fn new(payload: String) -> Self {
        Self {
            payload,
            unscoped: false,
        }
    }
}

impl CampaignService {
    pub(super) async fn verify_applied_panel_plan(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
    ) -> Result<(), LlmRunnerConsumerError> {
        if repository_session::context(attempt)[repository_session::KEY]
            [repository_session::PICTURE_SEAT]
            != true
        {
            return Ok(());
        }
        let current = ports
            .store()
            .get_llm_attempt_lean(&attempt.attempt_id)
            .map_err(picture_error)?;
        if !current.as_ref().is_some_and(|attempt| {
            repository_session::context(attempt)["pictureDelivery"]["opened"] == true
        }) {
            return Ok(());
        }
        let scope = self
            .consult_attempt_scope_ready(ports, root, attempt)
            .await?
            .ok_or_else(|| picture_error("scope unavailable for the adopted panel plan"))?;
        let inline = ports
            .store()
            .get_llm_attempt_payload(&attempt.attempt_id)
            .map_err(picture_error)?
            .ok_or_else(|| {
                picture_error("inline role material unavailable for the adopted panel plan")
            })?;
        let inline: Value = serde_json::from_str(&inline).map_err(LlmRunnerConsumerError::Json)?;
        let session = PictureSession {
            consumer,
            root,
            session: &attempt.session_id,
            scope: &scope,
        };
        let applied = session.plan_view().await?;
        if !panel_plan_matches(&applied, &inline) {
            return Err(picture_error(
                "runner applied different panel system text or tools",
            ));
        }
        Ok(())
    }

    pub(super) async fn prepare_picture_delivery(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        consumer: &LlmRunnerConsumer,
        root: &Path,
        scope: Option<&subc_client_rs::ScopeSelector>,
        send: &str,
        inline: &str,
    ) -> Result<Option<PictureSend>, LlmRunnerConsumerError> {
        let context = repository_session::context(attempt);
        let marker = &context[repository_session::KEY];
        let picture_seat = marker[repository_session::PICTURE_SEAT] == true;
        let module_hooks = marker[repository_session::MODULE_HOOKS] == true;
        // A seat that has its plan only for the hooks gets what it got inline.
        if marker.is_null()
            || marker[repository_session::PICTURE_SEAT_ORIGIN].is_string()
            || module_hooks && !picture_seat
        {
            return Ok(None);
        }
        let recorded = context.get("pictureDelivery");
        let unscoped_fallback = picture_seat && !repository_session::required(attempt);
        let can_adopt = consumer.adopt_open_advertised().await;
        if !can_adopt && !unscoped_fallback {
            if recorded.is_some() || picture_seat {
                return Err(picture_error(
                    "the adopted session's runner no longer declares adopt_open",
                ));
            }
            // The default runner's declaration enables the feature for the campaign.
            // A selected runner without it still receives picture paths, not uploads.
            match self.work.llm_runner_consumer().await {
                Ok(default) if default.adopt_open_advertised().await => {}
                _ => return Ok(None),
            }
        }
        let store = ports.store();
        let pictures = store
            .list_consult_evidence(&attempt.consult_id, Some(attempt.input_evidence_watermark))
            .map_err(picture_error)?
            .iter()
            .filter(|record| record.kind == "image_include")
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(picture_error)?
            .into_iter()
            .filter_map(|unit| match unit.payload {
                EvidencePayload::ImageInclude(image) => Some(image),
                _ => None,
            })
            .collect::<Vec<_>>();
        if pictures.is_empty() {
            return Ok(None);
        }
        if unscoped_fallback {
            let inline = serde_json::from_str(inline).map_err(LlmRunnerConsumerError::Json)?;
            return Ok(Some(PictureSend {
                payload: render_pictures(inline, &pictures, None),
                unscoped: true,
            }));
        }
        let send: Value = serde_json::from_str(send).map_err(LlmRunnerConsumerError::Json)?;
        let Some(scope) = scope.filter(|_| can_adopt) else {
            return if recorded.is_some() {
                Err(picture_error("the adopted session's scope is unavailable"))
            } else {
                Ok(Some(PictureSend::new(render_pictures(
                    send, &pictures, None,
                ))))
            };
        };
        let session = PictureSession {
            consumer,
            root,
            session: &attempt.session_id,
            scope,
        };
        let progress = if let Some(recorded) = recorded {
            serde_json::from_value(recorded.clone()).map_err(LlmRunnerConsumerError::Json)?
        } else {
            if eligible_pictures(&pictures).next().is_none()
                || (!picture_seat && !self.picture_model(attempt).await)
            {
                return Ok(Some(PictureSend::new(render_pictures(
                    send, &pictures, None,
                ))));
            }
            let Some(plan) = send.get("plan").filter(|plan| plan.is_object()) else {
                return Ok(Some(PictureSend::new(render_pictures(
                    send, &pictures, None,
                ))));
            };
            let Some(retention) =
                prefrontal_base::llm_runner_consumer::session_retention::opening_policy(
                    root,
                    &attempt.session_id,
                )
            else {
                return Ok(Some(PictureSend::new(render_pictures(
                    send, &pictures, None,
                ))));
            };
            PictureDelivery {
                revision: 0,
                scope: RecordedScope::capture(scope),
                plan: plan.clone(),
                retention_policy: json!(retention),
                opened: false,
                abandoned: false,
                uploads: BTreeMap::new(),
            }
        };
        let progress =
            drive_picture_delivery(store.as_ref(), attempt, &session, &pictures, progress).await?;
        if progress.opened {
            session.remember_opened();
        }
        if picture_seat && !progress.opened && !module_hooks {
            let inline = serde_json::from_str(inline).map_err(LlmRunnerConsumerError::Json)?;
            return Ok(Some(PictureSend {
                payload: render_pictures(inline, &pictures, None),
                unscoped: true,
            }));
        }
        Ok(Some(PictureSend::new(render_pictures(
            send,
            &pictures,
            Some(&progress),
        ))))
    }

    async fn picture_model(&self, attempt: &LlmAttemptRecord) -> bool {
        let Some(route) = frozen_attempt_route_key(attempt) else {
            return false;
        };
        let Ok((provider, model)) = split_route_key(&route) else {
            return false;
        };
        self.ctx
            .route_cooldown_recorder
            .model_fact(provider, model)
            .await
            .is_ok_and(|fact| fact.supports_vision == Some(true))
    }
}

fn panel_plan_matches(applied: &Value, inline: &Value) -> bool {
    let expected = inline["tools"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let Some(tools) = applied["tools"].as_array() else {
        return false;
    };
    applied["as_planned"] == true
        && applied["system"]["text"] == inline["system"]
        && tools.len() == expected.len()
        && expected.iter().all(|tool| {
            tools.iter().any(|applied| {
                applied["provider"] == prefrontal_core::MODULE_ID
                    && applied["name"] == tool["name"]
                    && applied["input_schema"] == tool["input_schema"]
                    && applied["description"] == tool["description"]
            })
        })
}

async fn drive_picture_delivery(
    store: &AlfonsoCoreStore,
    attempt: &LlmAttemptRecord,
    session: &PictureSession<'_>,
    pictures: &[ImageIncludeEvidence],
    mut progress: PictureDelivery,
) -> Result<PictureDelivery, LlmRunnerConsumerError> {
    if progress.scope != RecordedScope::capture(session.scope) {
        return Err(picture_error("the adopted session's scope changed"));
    }
    if progress.revision == 0 {
        progress.save(store, attempt)?;
    }
    if progress.abandoned {
        return Ok(progress);
    }
    if !progress.opened {
        match session
            .open(
                &format!("pictures:{}", attempt.send_id),
                &progress.plan,
                Some(&progress.retention_policy),
            )
            .await
        {
            Ok(reply) => {
                prefrontal_base::runner_head::check_applied(
                    "session.adopt",
                    &json!(reply),
                    &prefrontal_base::fetch_plan::plan::plan_identity(&progress.plan)
                        .map_err(picture_error)?,
                )
                .map_err(|error| picture_error(error.message))?;
                if !reply.owner_bound {
                    return Err(picture_error(
                        "session.adopt did not bind the attempt's scope",
                    ));
                }
                progress.opened = true;
            }
            Err(error) if refusal(&error) == Some(PictureRefusal::UnknownSession) => {
                progress.abandoned = true;
            }
            Err(error) => return Err(error),
        }
        progress.save(store, attempt)?;
    }
    if !progress.abandoned {
        for (picture, mime) in eligible_pictures(pictures) {
            if let Err(error) =
                stage_picture(store, attempt, session, &mut progress, picture, mime).await
            {
                match refusal(&error) {
                    Some(PictureRefusal::PathOnly) => {
                        progress
                            .uploads
                            .insert(picture.path.clone(), Upload::PathOnly);
                    }
                    Some(PictureRefusal::UnknownSession) => {
                        progress.opened = false;
                        progress.abandoned = true;
                    }
                    None => return Err(error),
                }
                progress.save(store, attempt)?;
                if progress.abandoned {
                    break;
                }
            }
        }
    }
    Ok(progress)
}

async fn stage_picture(
    store: &AlfonsoCoreStore,
    attempt: &LlmAttemptRecord,
    session: &PictureSession<'_>,
    progress: &mut PictureDelivery,
    picture: &ImageIncludeEvidence,
    mime: &str,
) -> Result<(), LlmRunnerConsumerError> {
    let bytes = checked_bytes(picture)?;
    let resume = match progress.uploads.get(&picture.path) {
        Some(Upload::PathOnly) => return Ok(()),
        Some(Upload::Begun(id) | Upload::Committed(id)) => {
            let id = id.clone();
            let status = session.status(&id).await?;
            if status.state == "committed" && status.received == picture.bytes {
                if matches!(progress.uploads[&picture.path], Upload::Begun(_)) {
                    progress
                        .uploads
                        .insert(picture.path.clone(), Upload::Committed(id));
                    progress.save(store, attempt)?;
                }
                return Ok(());
            }
            match status.state.as_str() {
                "open" if status.received <= picture.bytes => Some((id, status.received)),
                "gone" if status.received == 0 => None,
                _ => {
                    return Err(picture_error(format!(
                        "invalid picture upload status: {}",
                        status.state
                    )))
                }
            }
        }
        None => None,
    };
    let (upload_id, mut offset) = match resume {
        Some(resume) => resume,
        None => {
            let reply = session.begin(mime, picture.bytes, &picture.sha256).await?;
            progress
                .uploads
                .insert(picture.path.clone(), Upload::Begun(reply.upload_id.clone()));
            progress.save(store, attempt)?;
            (reply.upload_id, 0)
        }
    };
    for data in bytes[offset as usize..].chunks(CHUNK_BYTES) {
        let reply = session.append(&upload_id, offset, data).await?;
        offset += data.len() as u64;
        if reply.received != offset {
            return Err(picture_error(
                "runner acknowledged the wrong picture offset",
            ));
        }
    }
    let reply = session.commit(&upload_id).await?;
    if reply.state != "committed"
        || reply.bytes != picture.bytes
        || reply.sha256 != picture.sha256
        || reply.mime != mime
    {
        return Err(picture_error("runner committed different picture content"));
    }
    progress
        .uploads
        .insert(picture.path.clone(), Upload::Committed(upload_id));
    progress.save(store, attempt)
}

#[cfg(test)]
#[path = "picture_delivery_tests.rs"]
mod delivery_tests;

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn image(path: &str, data: &[u8]) -> ImageIncludeEvidence {
        ImageIncludeEvidence {
            path: path.into(),
            bytes: data.len() as u64,
            sha256: format!("{:x}", Sha256::digest(data)),
            base64_bytes: STANDARD.encode(data),
        }
    }

    #[test]
    fn picture_references_only_committed_uploads_and_keeps_paths_for_the_rest() {
        let png = image("not-a-png.txt", b"\x89PNG\r\n\x1a\n");
        let gif = image("not-a-gif.png", b"GIF89a");
        let mut too_big = png.clone();
        too_big.path = "large.png".into();
        too_big.bytes = MAX_PICTURE_BYTES + 1;
        let images = [png, gif, too_big];
        assert_eq!(
            eligible_pictures(&images)
                .map(|(image, mime)| (image.path.as_str(), mime))
                .collect::<Vec<_>>(),
            vec![("not-a-png.txt", "image/png")]
        );

        let send = json!({"prompt":"Read the evidence.", "plan":{"tool_items":[]}});
        let mut progress = PictureDelivery {
            revision: 3,
            scope: RecordedScope {
                scope_ref: "seat-scope".into(),
                scope_epoch: 1,
            },
            plan: send["plan"].clone(),
            retention_policy: json!({}),
            opened: true,
            abandoned: false,
            uploads: BTreeMap::from([
                ("not-a-png.txt".into(), Upload::Committed("settled".into())),
                ("large.png".into(), Upload::Begun("partial".into())),
            ]),
        };
        let prepared: Value =
            serde_json::from_str(&render_pictures(send.clone(), &images, Some(&progress))).unwrap();
        assert_eq!(
            prepared["content"],
            json!([{"type":"upload","upload_id":"settled"}])
        );
        assert!(prepared.get("plan").is_none());
        let prompt = prepared["prompt"].as_str().unwrap();
        assert!(prompt.contains("\"not-a-png.txt\" (8 bytes): attached"));
        assert!(prompt.contains("\"not-a-gif.png\" (6 bytes): not attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it."));
        assert!(prompt.contains("\"large.png\" (33554433 bytes): not attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it."));

        progress.abandoned = true;
        progress.opened = false;
        let fallback: Value =
            serde_json::from_str(&render_pictures(send.clone(), &images, Some(&progress))).unwrap();
        assert!(fallback.get("content").is_none());
        assert_eq!(fallback["plan"], send["plan"]);
        assert_eq!(
            fallback["prompt"]
                .as_str()
                .unwrap()
                .matches("not attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it.")
                .count(),
            3
        );
    }

    #[test]
    fn picture_selection_caps_the_number_before_uploading() {
        let pictures = (0..9)
            .map(|n| image(&format!("{n}.png"), b"\x89PNG\r\n\x1a\n"))
            .collect::<Vec<_>>();
        assert_eq!(eligible_pictures(&pictures).count(), 8);
        assert_eq!(eligible_pictures(&pictures).last().unwrap().0.path, "7.png");
    }

    #[test]
    fn adopted_panel_requires_the_same_persona_and_tool_facts_as_inline() {
        let inline = json!({"system":"Frozen panel role\n", "tools":[{"name":"record_finding", "description":"Record a finding", "input_schema":{"type":"object"}}]});
        let applied = json!({"as_planned":true, "system":{"text":"Frozen panel role\n"}, "tools":[{"name":"record_finding", "provider":prefrontal_core::MODULE_ID, "description":"Record a finding", "input_schema":{"type":"object"}}]});
        assert!(panel_plan_matches(&applied, &inline));
        let mut changed = applied.clone();
        changed["system"]["text"] = json!("Frozen panel role");
        assert!(!panel_plan_matches(&changed, &inline));
        changed = applied;
        changed["tools"][0]["input_schema"] = json!({"type":"string"});
        assert!(!panel_plan_matches(&changed, &inline));
    }
}
