//! Retained system-text surfaces for owner-written plan notes.

use std::collections::BTreeSet;

use prefrontal_core_store::runner_head_typed::{
    joined_system_text_digest, same_joined_system_text,
};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::runner_head::RunnerHeadPort;

const RETAIN_TEXT_MAX: usize = 64 * 1024;
pub(super) const SHORT_NOTE: &str = "Your system instructions changed. The update is too long to show here, so it applies in full at your next context rebuild.";
/// Sent when the runner reports a system-text change prefrontal can't describe
/// because it doesn't have the applied text.
pub(super) const UNSEEN_CHANGE_NOTE: &str = "Your system instructions changed since this session started. The new version applies in full at your next context rebuild.";

pub(super) struct Prepared {
    pub items: Value,
    pub note: Option<String>,
    pub changed: bool,
    pub fetch_micros: u64,
}

#[derive(Debug)]
pub(super) struct FetchFailure {
    pub provider: String,
    pub error: ErrorBody,
}

impl FetchFailure {
    fn new(item: &Value, error: ErrorBody) -> Self {
        Self {
            provider: item["provider"].as_str().unwrap_or_default().to_owned(),
            error,
        }
    }
}

fn snapshot_entry(item: &Value, reply: &Value) -> Result<Value, FetchFailure> {
    let text = if reply["system_text"]["text"].is_null() {
        ""
    } else {
        reply["system_text"]["text"].as_str().ok_or_else(|| {
            FetchFailure::new(
                item,
                ErrorBody::new(
                    "runner_head_text_invalid",
                    "the provider's tool.catalog answer returned a non-string system_text.text",
                ),
            )
        })?
    };
    // Keep the stamp even when the text is unchanged. The runner copies the
    // applied stamp into its replies.
    Ok(json!({
        "item": item,
        "catalog_digest": reply["catalog_digest"],
        "sha256": crate::persona::revision::sha256_hex_bytes(text.as_bytes()),
        "rich_ui": reply["system_text"]["rich_ui"],
        "text": text,
    }))
}

async fn fetch_item(
    port: &dyn RunnerHeadPort,
    item: &Value,
    plan: &Value,
    digest_only: bool,
) -> Result<Value, FetchFailure> {
    match port.fetch_system_text(item, plan, digest_only).await {
        Ok(reply) => Ok(reply),
        // A runner skips an optional item whose fetch fails. Do not cache a
        // digest for an absent item: the next probe must notice its return.
        Err(_) if item["optional"] == true => Ok(Value::Null),
        Err(error) => Err(FetchFailure::new(item, error)),
    }
}

pub(super) async fn prepare(
    port: &dyn RunnerHeadPort,
    plan: &Value,
    applied: &Value,
    last_sent: &Value,
    retained: &BTreeSet<String>,
) -> Result<Prepared, FetchFailure> {
    let start = std::time::Instant::now();
    let previous = last_sent.as_array().or_else(|| applied.as_array());
    let mut items = Vec::new();
    for item in plan["system_text_items"].as_array().into_iter().flatten() {
        let old = previous
            .into_iter()
            .flatten()
            .find(|entry| entry["item"] == *item);
        // Composition could not reach this provider. Reuse the accepted text
        // snapshot instead of letting the same outage block unrelated edits.
        if let Some(old) = old.filter(|_| reuse_unreachable(item, retained)) {
            items.push(old.clone());
            continue;
        }
        // The catalog digest covers the text and its composition. A stable
        // digest avoids transferring a full prompt on every composition.
        let digest = fetch_item(port, item, plan, true).await?;
        let catalog_digest = digest["catalog_digest"].as_str();
        // An entry stored before core kept the rich-UI stamp has no `rich_ui`
        // key, so it is fetched once more to learn the stamp it was served with.
        if let Some(old) = old.filter(|old| {
            catalog_digest.is_some()
                && old["catalog_digest"].as_str() == catalog_digest
                && old.get("rich_ui").is_some()
        }) {
            items.push(old.clone());
            continue;
        }
        let reply = if digest.is_null() && item["optional"] == true {
            digest
        } else {
            fetch_item(port, item, plan, false).await?
        };
        items.push(snapshot_entry(item, &reply)?);
    }
    // Identical item bytes can reuse a digest even when the stored snapshot
    // omitted long text. If item bytes changed, fetch any omitted texts again
    // so the digest reflects their bytes and positions in the new surface.
    let mut joined = previous
        .filter(|previous| surface_hashes(previous).eq(surface_hashes(&items)))
        .and_then(|previous| stored_joined_digest(previous))
        .map(str::to_owned);
    if joined.is_none() {
        for entry in &mut items {
            let item = &entry["item"];
            if entry["text"].is_null() && !reuse_unreachable(item, retained) {
                let reply = fetch_item(port, item, plan, false).await?;
                *entry = snapshot_entry(item, &reply)?;
            }
        }
        joined = joined_system_text_digest(&items);
    }
    for entry in &mut items {
        let object = entry.as_object_mut().expect("snapshot item is an object");
        object.remove("joined_sha256");
        if object
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(|text| text.len() > RETAIN_TEXT_MAX)
        {
            object.remove("text");
        }
    }
    // Keep the digest with its array when the store archives or restores a
    // generation. An empty array already determines the joined bytes.
    if let (Some(first), Some(joined)) = (items.first_mut(), joined) {
        first["joined_sha256"] = json!(joined);
    }
    // A stamp-only change counts as changed, so the refresh sends the plan
    // again, but it gets no note: the head's instructions read the same, and
    // only the stamp the runner puts on replies moves.
    let changed = previous.is_some_and(|previous| {
        surface_hashes(previous).ne(surface_hashes(&items))
            || surface_stamps(previous).ne(surface_stamps(&items))
    });
    let items = Value::Array(items);
    Ok(Prepared {
        note: system_note(last_sent, &items),
        items,
        changed,
        fetch_micros: start.elapsed().as_micros().min(u64::MAX as u128) as u64,
    })
}

fn reuse_unreachable(item: &Value, retained: &BTreeSet<String>) -> bool {
    item["optional"] != true
        && item["provider"]
            .as_str()
            .is_some_and(|provider| retained.contains(provider))
}

fn surface_hashes(items: &[Value]) -> impl Iterator<Item = &Value> {
    items.iter().map(|entry| &entry["sha256"])
}

/// Each item's rich-UI stamp, null when the item has none or the entry
/// predates stamp tracking.
fn surface_stamps(items: &[Value]) -> impl Iterator<Item = &Value> {
    items.iter().map(|entry| &entry["rich_ui"])
}

fn stored_joined_digest(items: &[Value]) -> Option<&str> {
    items.first()?.get("joined_sha256")?.as_str()
}

fn system_note(last_sent: &Value, pending: &Value) -> Option<String> {
    if same_joined_system_text(last_sent, pending) != Some(false) {
        return None;
    }
    let mut changed = Vec::new();
    let mut removed = Vec::new();
    let none = Value::Null;
    // Items are matched by identity, so an item added or moved in the plan is
    // never compared against a different item's text.
    let last_sent_entry = |item: &Value| {
        last_sent
            .as_array()
            .into_iter()
            .flatten()
            .find(|old| old["item"] == *item)
            .unwrap_or(&none)
    };
    for entry in pending.as_array().into_iter().flatten() {
        let old = last_sent_entry(&entry["item"]);
        if old["sha256"] == entry["sha256"] {
            continue;
        }
        let Some(text) = entry["text"].as_str() else {
            return Some(SHORT_NOTE.into());
        };
        if !old.is_null() && old["text"].as_str().is_none() {
            return Some(SHORT_NOTE.into());
        }
        let before = paragraphs(old["text"].as_str().unwrap_or_default());
        let after = paragraphs(text);
        let mut cursor = 0;
        for paragraph in &after {
            if let Some(position) = before[cursor..].iter().position(|old| old == paragraph) {
                cursor += position + 1;
            } else {
                changed.push(*paragraph);
            }
        }
        removed.extend(before.iter().filter(|old| !after.contains(old)));
    }
    // An item that left the plan entirely takes all its paragraphs with it.
    for old in last_sent.as_array().into_iter().flatten() {
        let still_present = pending
            .as_array()
            .into_iter()
            .flatten()
            .any(|entry| entry["item"] == old["item"]);
        if still_present {
            continue;
        }
        let Some(text) = old["text"].as_str() else {
            return Some(SHORT_NOTE.into());
        };
        removed.extend(paragraphs(text));
    }
    if !removed.is_empty() {
        // A paragraph removed from one item may still be supplied by another.
        let pending_paragraphs: BTreeSet<_> = pending
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["text"].as_str())
            .flat_map(paragraphs)
            .collect();
        removed.retain(|paragraph| !pending_paragraphs.contains(paragraph));
    }
    let mut note = String::from("Your system instructions changed.");
    if !changed.is_empty() {
        note.push_str(" The changed part now reads:\n\n");
        note.push_str(&changed.join("\n\n"));
    }
    if !removed.is_empty() {
        note.push_str("\n\nThis part no longer applies:\n\n");
        note.push_str(&removed.join("\n\n"));
    }
    note.push_str("\n\nFollow the updated instructions from now on.");
    Some(
        if note.len() > cortexkit_role_llm_runner::plan_notes::SYSTEM_NOTE_MAX {
            SHORT_NOTE.into()
        } else {
            note
        },
    )
}

/// Blank-line separated paragraphs, without empty ones, so an item that is new
/// to the plan has nothing to retire.
fn paragraphs(text: &str) -> Vec<&str> {
    text.split("\n\n")
        .filter(|paragraph| !paragraph.trim().is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{prepare, same_joined_system_text, system_note};
    use crate::runner_head::RunnerHeadPort;
    use serde_json::{json, Value};
    use subc_protocol::ErrorBody;

    #[tokio::test]
    async fn prepare_passes_plan_carried_facts_unchanged_to_both_fetches() {
        struct Port(std::sync::Mutex<Vec<(Value, bool)>>);
        #[async_trait::async_trait]
        impl RunnerHeadPort for Port {
            async fn call(&self, _: &str, _: Value) -> Result<Value, ErrorBody> {
                panic!("preparing text must not call the runner")
            }

            async fn fetch_system_text(
                &self,
                item: &Value,
                _: &Value,
                digest_only: bool,
            ) -> Result<Value, ErrorBody> {
                self.0.lock().unwrap().push((item.clone(), digest_only));
                Ok(json!({"catalog_digest":"digest", "system_text":{"text":"provider text"}}))
            }
        }
        let item = json!({
            "provider":"declaring-provider", "params":{},
            "facts":{
                "harness":{"facts":["files"],"id":"broca"}, "idle_start":["sender"],
                "model":{"id":"model","provider":"vendor"}, "tools":["read"]
            }
        });
        let plan = json!({"system_text_items":[item]});
        let port = Port(Default::default());
        let prepared = prepare(
            &port,
            &plan,
            &Value::Null,
            &Value::Null,
            &Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            *port.0.lock().unwrap(),
            [(item.clone(), true), (item.clone(), false)]
        );
        assert_eq!(prepared.items[0]["item"], item);
    }

    fn entry(item: &str, text: &str) -> serde_json::Value {
        json!({
            "item": {"id": item},
            "sha256": crate::persona::revision::sha256_hex_bytes(text.as_bytes()),
            "text": text,
        })
    }

    #[test]
    fn joined_system_text_ignores_empty_items_but_does_not_trim() {
        let applied = json!([entry("before", "Keep this."), entry("after", "Then that.")]);
        let pending = json!([
            entry("renamed", "Keep this."),
            entry("empty", ""),
            entry("after", "Then that.")
        ]);
        assert!(system_note(&applied, &pending).is_none());
        assert!(system_note(&json!([]), &json!([entry("empty", "")])).is_none());
        assert!(system_note(&json!([]), &json!([entry("whitespace", " ")])).is_some());
    }

    #[test]
    fn byte_changes_without_paragraph_edits_still_get_a_nonempty_note() {
        let applied = json!([entry("persona", "First.\n\nSecond.")]);
        let pending = json!([entry("persona", "First.\n\n\n\nSecond.")]);
        let note = system_note(&applied, &pending).unwrap();
        assert_eq!(
            note,
            "Your system instructions changed.\n\nFollow the updated instructions from now on."
        );
    }

    #[test]
    fn truncated_snapshots_need_a_saved_digest_to_compare_joined_text() {
        let text = "é".repeat(super::RETAIN_TEXT_MAX / 2 + 1);
        let first = json!([
            entry("persona", &text),
            entry("extra", "Extra instructions.")
        ]);
        let second = json!([entry("persona", &format!("{text}\n\nExtra instructions."))]);
        let mut truncated = first.clone();
        truncated[0].as_object_mut().unwrap().remove("text");
        assert_eq!(same_joined_system_text(&truncated, &second), None);
        truncated[0]["joined_sha256"] = json!(crate::persona::revision::sha256_hex_bytes(
            format!("{text}\n\nExtra instructions.").as_bytes()
        ));
        assert_eq!(same_joined_system_text(&truncated, &second), Some(true));
        assert!(system_note(&truncated, &second).is_none());
    }

    #[test]
    fn a_removed_paragraph_is_named_in_the_note() {
        let applied = json!([entry("persona", "Keep it short.\n\nNever push to main.")]);
        let pending = json!([entry("persona", "Keep it short.")]);
        let note = system_note(&applied, &pending).expect("a removal is a change");
        assert_eq!(
            note,
            "Your system instructions changed.\n\nThis part no longer applies:\n\nNever push to main.\n\nFollow the updated instructions from now on."
        );
    }

    #[test]
    fn items_are_compared_by_identity_not_position() {
        let applied = json!([
            entry("persona", "Keep it short."),
            entry("board", "Post status.")
        ]);
        let pending = json!([
            entry("guide", "Read the guide."),
            entry("persona", "Keep it short."),
            entry("board", "Post status.")
        ]);
        let note = system_note(&applied, &pending).expect("an added item is a change");
        assert_eq!(
            note,
            "Your system instructions changed. The changed part now reads:\n\nRead the guide.\n\nFollow the updated instructions from now on."
        );
    }

    #[test]
    fn a_reworded_paragraph_shows_the_new_text_and_retires_the_old() {
        let applied = json!([entry("persona", "Ask early.")]);
        let pending = json!([entry("persona", "Ask as soon as you are stuck.")]);
        let note = system_note(&applied, &pending).expect("a rewording is a change");
        assert_eq!(
            note,
            "Your system instructions changed. The changed part now reads:\n\nAsk as soon as you are stuck.\n\nThis part no longer applies:\n\nAsk early.\n\nFollow the updated instructions from now on."
        );
    }

    #[test]
    fn plan_note_does_not_retire_text_present_in_another_item() {
        let applied = json!([
            entry("persona", "Ask early."),
            entry("guide", "Ask early.\n\nPost a board update.")
        ]);
        let pending = json!([entry("persona", "Ask early.")]);
        let note = system_note(&applied, &pending).expect("the board instruction was removed");
        let retired = note
            .split_once("This part no longer applies:\n\n")
            .expect("the note names retired instructions")
            .1;
        assert!(retired.contains("Post a board update."), "{note}");
        assert!(!retired.contains("Ask early."), "{note}");
    }
}
