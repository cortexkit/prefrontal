//! What a person reads about an agent whose chat didn't start, or that takes no
//! turn in it.

use prefrontal_core_store::hire_request::{CatalogHireStartStatus, HireFailure};
use serde_json::{json, Value};

use crate::fetch_plan::required::Unserved;

/// The `status` object of `agent.details` and of a fleet row.
pub fn value(status: &CatalogHireStartStatus) -> Value {
    match status {
        CatalogHireStartStatus::WaitingForPersona => {
            json!({"state":"waiting", "text":"Waiting for its persona to arrive from the catalog"})
        }
        CatalogHireStartStatus::WaitsForModule(hold) => {
            let mut value = json!({"state":"waiting", "code":hold["reason"]});
            if let Ok(unserved) = serde_json::from_value::<Unserved>(hold.clone()) {
                value["text"] = json!(unserved.message());
            }
            if let Some(card) = hold["card_id"].as_str() {
                value["card_id"] = json!(card);
            }
            value
        }
        CatalogHireStartStatus::StartFailed { failure, retrying } => {
            let mut value = json!({"state":"failed", "code":failure.code, "retrying":retrying,
                "text":format!("{} {}", reason(failure), advice(&failure.code, *retrying))});
            if let Some(detail) = &failure.detail {
                value["detail"] = json!(detail);
            }
            value
        }
    }
}

fn reason(failure: &HireFailure) -> String {
    let text = match failure.code.as_str() {
        "note_failed" => "Its chat started, but its first message couldn't be sent.",
        _ if failure.detail.is_some() => "Couldn't start its chat.",
        "start_failed" => "Couldn't start its chat.",
        "model_not_offered" => {
            "Couldn't start its chat: the model isn't offered on this computer any more."
        }
        "folder_missing" => "Couldn't start its chat: the start folder no longer exists.",
        "folder_not_approved" => {
            "Couldn't start its chat: the start folder isn't approved for this project."
        }
        "placement_root_changed" => {
            "Couldn't start its chat: the start folder no longer belongs to the project."
        }
        "runner_unavailable" => {
            "Couldn't start its chat: the program that runs it isn't answering."
        }
        "runner_busy" => "Couldn't start its chat: the program that runs it is busy.",
        "runner_unsupported" | "harness_not_supported" => {
            "Couldn't start its chat: the program that runs it can't start new chats."
        }
        "persona_not_ready" => "Couldn't start its chat: the persona isn't ready yet.",
        "rootless_workspace_unavailable" => {
            "Couldn't start its chat: its working folder can't be opened."
        }
        "workspace_root_unset" => "Couldn't start its chat: the workspace has no folder yet.",
        "workspace_root_not_approved" => {
            "Couldn't start its chat: the workspace's folder isn't approved yet."
        }
        "workspace_root_not_on_this_computer" => {
            "Couldn't start its chat: the workspace's folder isn't on this computer."
        }
        code => return format!("Couldn't start its chat ({code})."),
    };
    match &failure.detail {
        Some(detail) => format!("{text} {detail}"),
        None => text.to_owned(),
    }
}

fn advice(code: &str, retrying: bool) -> &'static str {
    match (code, retrying) {
        ("model_not_offered", true) => "CortexKit tries again by itself. If the model is gone for good, retire this Fonso and hire it with another one.",
        (_, true) => "CortexKit tries again by itself.",
        ("runner_unsupported" | "harness_not_supported", false) => "Update it, then retire this Fonso and hire it again.",
        (_, false) => "Retire this Fonso and hire it again.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(code: &str, detail: Option<&str>, retrying: bool) -> Value {
        value(&CatalogHireStartStatus::StartFailed {
            failure: HireFailure {
                code: code.into(),
                detail: detail.map(str::to_owned),
            },
            retrying,
        })["text"]
            .clone()
    }

    #[test]
    fn the_advice_follows_from_the_code_and_whether_core_goes_on() {
        for (code, detail, retrying, expected) in [
            ("start_failed", None, true, "Couldn't start its chat. CortexKit tries again by itself."),
            (
                "start_failed",
                Some("The team-rules module didn't answer in time."),
                false,
                "Couldn't start its chat. The team-rules module didn't answer in time. Retire this Fonso and hire it again.",
            ),
            (
                "model_not_offered",
                None,
                true,
                "Couldn't start its chat: the model isn't offered on this computer any more. CortexKit tries again by itself. If the model is gone for good, retire this Fonso and hire it with another one.",
            ),
            (
                "model_not_offered",
                None,
                false,
                "Couldn't start its chat: the model isn't offered on this computer any more. Retire this Fonso and hire it again.",
            ),
            (
                "runner_unsupported",
                None,
                false,
                "Couldn't start its chat: the program that runs it can't start new chats. Update it, then retire this Fonso and hire it again.",
            ),
            (
                "harness_not_supported",
                None,
                false,
                "Couldn't start its chat: the program that runs it can't start new chats. Update it, then retire this Fonso and hire it again.",
            ),
            (
                "note_failed",
                None,
                true,
                "Its chat started, but its first message couldn't be sent. CortexKit tries again by itself.",
            ),
            (
                "note_failed",
                Some("The team-rules module didn't answer in time."),
                true,
                "Its chat started, but its first message couldn't be sent. The team-rules module didn't answer in time. CortexKit tries again by itself.",
            ),
        ] {
            assert_eq!(text(code, detail, retrying), expected);
        }
    }
}
