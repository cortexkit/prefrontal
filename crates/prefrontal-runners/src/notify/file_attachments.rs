use std::path::PathBuf;

use super::*;
use crate::artifacts_v2::{self, ArtifactCaller, CopyFailure, PrivateCopy};

fn path(selector: &str, project: Option<&str>) -> Result<PathBuf, ErrorBody> {
    let home = || crate::user_home().ok_or_else(|| refusal("notice.attachment_unreadable"));
    let resolved = if selector == "~" {
        home()?
    } else if let Some(rest) = selector.strip_prefix("~/") {
        home()?.join(rest)
    } else if selector.starts_with('~') {
        return Err(refusal("notice.attachment_unreadable"));
    } else if std::path::Path::new(selector).is_absolute() {
        PathBuf::from(selector)
    } else {
        PathBuf::from(project.ok_or_else(|| refusal("notice.attachment_project_required"))?)
            .join(selector)
    };
    std::fs::canonicalize(resolved).map_err(|_| refusal("notice.attachment_unreadable"))
}

pub(super) fn seal(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    agent_id: &str,
    content: &mut UserNoticeContent,
) -> Result<(), ErrorBody> {
    let Some(stored) = &content.attachments else {
        return Ok(());
    };
    let mut items: Vec<Value> = serde_json::from_str(stored).expect("validated attachments");
    let paths: Vec<_> = items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            let selector = match item {
                Value::String(text) => {
                    let lower = text.to_ascii_lowercase();
                    if text.starts_with("art_")
                        || lower.starts_with("https://")
                        || lower.starts_with("http://")
                    {
                        return None;
                    }
                    text.as_str()
                }
                Value::Object(object) => object.get("path")?.as_str()?,
                _ => unreachable!("validated attachment shape"),
            };
            Some((index, selector.to_owned()))
        })
        .collect();
    if paths.is_empty() {
        return Ok(());
    }
    let agent = store
        .get_agent_row(agent_id)
        .map_err(storage)?
        .ok_or_else(|| refusal("notice.attachment_identity_required"))?;
    let head = store
        .session_scope_for_ref(&scope.scope_ref)
        .map_err(storage)?
        .ok_or_else(|| refusal("notice.attachment_identity_required"))?;
    let project = crate::agent_project::project_key(store, &agent, &head);
    let caller = ArtifactCaller {
        agent_id: agent_id.to_owned(),
        project_id: agent.project_id,
    };
    let max_bytes = artifacts_v2::load_max_bytes(store)
        .map_err(|_| refusal("notice.attachment_seal_failed"))?
        .unsigned_abs();
    // Copy and check every source before publishing any artifact. A failed
    // source must never leave a notice containing a machine-local path.
    let mut files = Vec::new();
    for (index, selector) in paths {
        let path = path(&selector, project.as_deref())?;
        let file =
            std::fs::File::open(&path).map_err(|_| refusal("notice.attachment_unreadable"))?;
        let metadata = file
            .metadata()
            .map_err(|_| refusal("notice.attachment_unreadable"))?;
        if !metadata.is_file() {
            return Err(refusal("notice.attachment_unreadable"));
        }
        let copy = PrivateCopy::of_file(&file, max_bytes).map_err(|failure| {
            refusal(match failure {
                CopyFailure::Source(_) => "notice.attachment_unreadable",
                CopyFailure::TooLarge { .. } => "notice.attachment_too_large",
                CopyFailure::Store(_) => "notice.attachment_seal_failed",
            })
        })?;
        files.push((index, path, copy));
    }
    for (index, path, copy) in files {
        let title = items[index]["title"]
            .as_str()
            .filter(|title| !title.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| path.file_name().unwrap().to_string_lossy().into_owned());
        let mime = items[index]["mime"]
            .as_str()
            .filter(|mime| !mime.trim().is_empty())
            .unwrap_or_else(|| artifacts_v2::mime_for_path(&path));
        let (artifact, _) = copy
            .publish(store, &caller, &title, mime, Some(&path))
            .map_err(|_| refusal("notice.attachment_seal_failed"))?;
        let mut pointer = json!({"artifact_id":artifact.artifact_id});
        if let Some(title) = items[index].get("title") {
            pointer["title"] = title.clone();
        }
        items[index] = pointer;
    }
    content.attachments =
        Some(serde_json::to_string(&items).expect("attachment pointers serialize"));
    Ok(())
}
