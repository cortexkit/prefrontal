use prefrontal_core::rooms::{RoomIdentity, RoomKind, RoomMemberRecord, RoomMemberRole};
use serde_json::Value;

pub fn room_mention_pushes_with_person_names(
    result: &Value,
    person_names: &[String],
) -> Vec<crate::push_sender::PlannedRoomMentionPush> {
    let Some(events) = result.get("events").and_then(Value::as_array) else {
        return Vec::new();
    };
    let room_id = result
        .pointer("/snapshot/room/roomId")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let room_title = result
        .pointer("/snapshot/room/title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let operator = prefrontal_core_store::operator_identity();
    let members = result
        .pointer("/snapshot/members")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let author_name = |harness: &str, session_id: &str| {
        members
            .iter()
            .find(|member| {
                member["identity"]["harness"].as_str() == Some(harness)
                    && member["identity"]["sessionId"].as_str() == Some(session_id)
            })
            .and_then(|member| member["displayName"].as_str())
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(session_id)
            .to_owned()
    };
    let mut mentions = Vec::new();
    let mut names = room_post_mention_names(&members);
    names.extend_from_slice(person_names);
    for event in events {
        // Probe the written name independently of the canonical matcher: a
        // parsing regression must log why a room-mention push was not planned.
        let names_person = event["kind"].as_str() == Some("post")
            && event["body"]["text"].as_str().is_some_and(|text| {
                let text = text.to_lowercase();
                names.iter().any(|name| {
                    let mention = format!("@{}", name.to_lowercase());
                    text.match_indices(&mention).any(|(at, matched)| {
                        text[..at]
                            .chars()
                            .next_back()
                            .is_none_or(|c| !c.is_alphanumeric() && c != '_')
                            && text[at + matched.len()..]
                                .chars()
                                .next()
                                .is_none_or(|c| !c.is_alphanumeric() && c != '_' && c != '-')
                    })
                })
            });
        let named_post = event["kind"].as_str() == Some("post")
            && event["body"]["text"]
                .as_str()
                .is_some_and(|text| names.iter().any(|name| names_person_by_name(text, name)));
        let log_no_plan = |reason: &str| {
            if names_person {
                crate::push_sender::log_room_mention_issue_once(
                    event["roomId"].as_str().unwrap_or(room_id),
                    &event["seq"].to_string(),
                    &format!("no_plan:{reason}"),
                    |line| eprintln!("{line}"),
                );
            }
        };
        let floor = event["kind"].as_str()
            == Some(prefrontal_core::rooms::types::RoomEventKind::StageGrant.as_str())
            && event["body"]["target"]["harness"].as_str() == Some(operator.harness.as_str())
            && event["body"]["target"]["sessionId"].as_str() == Some(operator.session_id.as_str());
        if event["kind"].as_str() != Some("post") && !floor {
            continue;
        }
        let (Some(harness), Some(session_id)) = (
            event["author"]["harness"].as_str(),
            event["author"]["sessionId"].as_str(),
        ) else {
            log_no_plan("missing_author_identity");
            continue;
        };
        if harness == operator.harness && session_id == operator.session_id {
            log_no_plan("self_authored");
            continue;
        }
        let Some(seq) = event["seq"].as_i64() else {
            log_no_plan("missing_sequence");
            continue;
        };
        let text = if floor {
            "You have the floor"
        } else {
            let Some(text) = event["body"]["text"].as_str() else {
                continue;
            };
            text
        };
        if !floor && !named_post {
            log_no_plan("name_not_matched");
            continue;
        }
        mentions.push(crate::push_sender::PlannedRoomMentionPush {
            room_id: room_id.to_owned(),
            room_title: room_title.to_owned(),
            post_seq: seq,
            post_text: text.to_owned(),
            author_agent_id: members
                .iter()
                .find(|member| {
                    member["identity"]["harness"].as_str() == Some(harness)
                        && member["identity"]["sessionId"].as_str() == Some(session_id)
                })
                .and_then(|member| member["agentId"].as_str())
                .map(str::to_owned),
            author_name: author_name(harness, session_id),
            event_at_ms: event["createdAt"].as_i64().unwrap_or(0),
            reason: floor.then_some("floor"),
        });
    }
    mentions
}

/// The person's current display name and the historical aliases remain valid
/// in old posts. Only the display name is shown to members.
fn room_post_mention_names(members: &[Value]) -> Vec<String> {
    let operator = prefrontal_core_store::operator_identity();
    let person = |member: &Value| {
        member["identity"]["harness"].as_str() == Some(operator.harness.as_str())
            && member["identity"]["sessionId"].as_str() == Some(operator.session_id.as_str())
    };
    let mut names = members
        .iter()
        .filter(|member| person(member))
        .filter_map(|member| member["displayName"].as_str())
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    names.push(operator.session_id.clone());
    names.push("User".into());
    names
}

/// Whether `text` writes exactly this `@`-name with the room post's token
/// boundaries. `@all` is a broadcast, so it never counts.
fn names_person_by_name(text: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let post = prefrontal_core::rooms::cadence::CadencePost {
        seq: 0,
        author: &RoomIdentity::new("", ""),
        author_is_chair: false,
        room_mode: RoomKind::Channel,
        reply_to_author: None,
        text,
        thread_root: None,
        urgent: false,
    };
    // A synthetic member carries the one name being checked, so the parsed
    // mentions say whether the text names it.
    let identity = RoomIdentity::new("mention-name", name);
    let record = RoomMemberRecord {
        room_id: String::new(),
        identity: identity.clone(),
        agent_id: None,
        display_name: Some(name.to_owned()),
        role: RoomMemberRole::Member,
        rsvp: prefrontal_core::rooms::types::RoomRsvp::Accepted,
        ack_cursor: 0,
        signal_watermark: 0,
        served_seq: 0,
        last_route: None,
        created_at: 0,
        updated_at: 0,
    };
    post.canonical_mentions(&[&record]).0.contains(&identity)
}
