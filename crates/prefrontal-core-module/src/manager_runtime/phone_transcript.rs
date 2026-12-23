use super::{ManagerOpError, ManagerRuntime};
use prefrontal_core_store::phone_message::PhoneMessageTranscriptTurn;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

fn is_person_row(row: &Value) -> bool {
    row["role"] == "user" && row["notice"] != true
}

fn is_person_part(part: &Value) -> bool {
    part["type"] == "text" && part["host"] != true && part.get("host_code").is_none()
}

impl ManagerRuntime {
    pub(crate) fn link_and_decorate_phone_message_turns(
        &self,
        session: &str,
        reply: &mut Value,
    ) -> Result<(), ManagerOpError> {
        let turns = Self::phone_message_transcript_turns(reply);
        self.store
            .link_pending_phone_messages_to_transcript(session, &turns)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let ids = self
            .store
            .phone_message_turn_ids(session)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        Self::decorate_phone_message_turns(reply, &ids);
        Ok(())
    }

    pub(super) fn phone_message_transcript_turns(reply: &Value) -> Vec<PhoneMessageTranscriptTurn> {
        let mut seen = HashSet::new();
        let mut turns = Vec::new();
        for row in reply["messages"].as_array().into_iter().flatten() {
            let Some(created_at_ms) = row["createdAtMs"].as_i64().filter(|_| is_person_row(row))
            else {
                continue;
            };
            let mut add = |source: &Value| {
                let (Some(message_id), Some(text)) =
                    (source["messageId"].as_str(), source["text"].as_str())
                else {
                    return;
                };
                if !message_id.is_empty() && seen.insert(message_id.to_string()) {
                    turns.push(PhoneMessageTranscriptTurn {
                        message_id: message_id.to_string(),
                        created_at_ms,
                        ordinal: row["ordinal"].as_i64(),
                        text: text.to_string(),
                    });
                }
            };
            if row["personPartsOnly"] == true {
                // The carrier row is not itself a person message. Only the
                // verified words parts carry message IDs in this projection.
                for part in row["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|p| is_person_part(p))
                {
                    add(part);
                }
            } else {
                add(row);
            }
        }
        turns
    }

    pub(super) fn decorate_phone_message_turns(reply: &mut Value, ids: &HashMap<String, String>) {
        let Some(turns) = reply.get_mut("messages").and_then(Value::as_array_mut) else {
            return;
        };
        // Only a confirmed host user-message identity can carry a phone id.
        let decorate = |value: &mut Value, person: bool| {
            let id = person
                .then(|| value["messageId"].as_str().and_then(|mid| ids.get(mid)))
                .flatten();
            if let Some(object) = value.as_object_mut() {
                object.remove("clientMessageId");
                if let Some(id) = id {
                    object.insert("clientMessageId".into(), json!(id));
                }
            }
        };
        for turn in turns {
            let person = is_person_row(turn);
            let framed = turn["personPartsOnly"] == true;
            decorate(turn, person && !framed);
            if framed {
                for part in turn
                    .get_mut("parts")
                    .and_then(Value::as_array_mut)
                    .into_iter()
                    .flatten()
                {
                    let person = person && is_person_part(part);
                    decorate(part, person);
                }
            }
        }
    }
}
