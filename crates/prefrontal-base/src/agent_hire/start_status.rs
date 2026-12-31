//! What a person reads about an agent whose chat didn't start, or that takes no
//! turn in it.

use prefrontal_core::causes::{hire, restore, Cause};
use prefrontal_core_store::{
    fonso_admission::FonsoWait,
    hire_request::{AppStartStatus, CatalogHireStartStatus, HireFailure},
    import_run::ImportedStart,
};
use prefrontal_ground::cause_answer;
use serde_json::{json, Value};

use crate::fetch_plan::required::Unserved;

/// The status of a Fonso whose imported chat hasn't started. It leads to the import,
/// where the person can let the chat go on.
fn imported(start: &ImportedStart) -> Value {
    let mut status = match &start.row.failure {
        Some(stopped) => {
            let (text, _) = crate::import_run::failure_view(stopped);
            let mut status =
                json!({"state":"failed", "code":stopped.code, "retrying":false, "text":text});
            let cause = crate::import_run::failure_cause(&start.row, stopped);
            cause_answer::add_to(&mut status, [cause]);
            status
        }
        None => json!({"state":"waiting", "code":"import_starting",
            "text":"Its imported chat is being started again."}),
    };
    status["import"] = json!({"importId":start.import_id, "rowId":start.row.row_id});
    status
}

/// The `status` object of `agent.details` and of a fleet row.
pub fn app_value(status: &AppStartStatus) -> Value {
    let wait = match status {
        AppStartStatus::Hire(status) => return value(status),
        AppStartStatus::Import(start) => return imported(start),
        AppStartStatus::Admission(wait) => *wait,
    };
    if wait == FonsoWait::NotHere {
        return Value::Null;
    }
    let code = wait.reason();
    // Nothing ends these two by itself: another computer answers, or there is no chat.
    let mut status = match wait {
        FonsoWait::Replaced | FonsoWait::ChatMissing => {
            json!({"state":"failed", "retrying":false})
        }
        _ => json!({"state":"waiting"}),
    };
    status["code"] = json!(code);
    status["text"] = json!(restore::admission_wait_text(code));
    cause_answer::add_to(&mut status, [restore::fonso_admission_wait(code)]);
    status
}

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
        CatalogHireStartStatus::StartFailed {
            failure,
            retrying,
            harness,
        } => {
            let mut value = json!({"state":"failed", "code":failure.code, "retrying":retrying,
                "text":format!("{} {}", reason(failure), advice(&failure.code, *retrying))});
            if let Some(detail) = &failure.detail {
                value["detail"] = json!(detail);
            }
            cause_answer::add_to(
                &mut value,
                [start_cause(&failure.code, *retrying, harness.as_deref())],
            );
            value
        }
    }
}

pub fn start_cause(code: &str, retrying: bool, harness: Option<&str>) -> Cause {
    match code {
        // The stored detail is prose; it does not carry a module id.
        "note_failed" => hire::hire_first_message_unsent(None, retrying),
        "model_not_offered" => hire::hire_model_not_offered(retrying),
        "folder_missing" => hire::hire_folder_missing(retrying),
        "folder_not_approved" => hire::hire_folder_not_approved(retrying),
        "placement_root_changed" => hire::hire_folder_left_project(retrying),
        "runner_unavailable" => hire::hire_program_unreachable(retrying, harness),
        "runner_busy" => hire::hire_program_busy(retrying, harness),
        "runner_unsupported" | "harness_not_supported" => {
            hire::hire_program_too_old(retrying, harness)
        }
        "persona_not_ready" => hire::hire_persona_not_ready(retrying),
        "rootless_workspace_unavailable" => hire::hire_own_folder_unavailable(retrying),
        "workspace_root_unset" => hire::hire_workspace_without_folder(retrying),
        "workspace_root_not_approved" => hire::hire_workspace_folder_not_approved(retrying),
        "workspace_root_not_on_this_computer" => hire::hire_workspace_folder_elsewhere(retrying),
        _ => hire::hire_chat_not_started(None, retrying),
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

    #[test]
    fn causes_baseline_hire_failure_states() {
        for ((code, reason), expected_cause) in [
            (
                "note_failed",
                "Its chat started, but its first message couldn't be sent.",
            ),
            ("start_failed", "Couldn't start its chat."),
            (
                "model_not_offered",
                "Couldn't start its chat: the model isn't offered on this computer any more.",
            ),
            (
                "folder_missing",
                "Couldn't start its chat: the start folder no longer exists.",
            ),
            (
                "folder_not_approved",
                "Couldn't start its chat: the start folder isn't approved for this project.",
            ),
            (
                "placement_root_changed",
                "Couldn't start its chat: the start folder no longer belongs to the project.",
            ),
            (
                "runner_unavailable",
                "Couldn't start its chat: the program that runs it isn't answering.",
            ),
            (
                "runner_busy",
                "Couldn't start its chat: the program that runs it is busy.",
            ),
            (
                "runner_unsupported",
                "Couldn't start its chat: the program that runs it can't start new chats.",
            ),
            (
                "harness_not_supported",
                "Couldn't start its chat: the program that runs it can't start new chats.",
            ),
            (
                "persona_not_ready",
                "Couldn't start its chat: the persona isn't ready yet.",
            ),
            (
                "rootless_workspace_unavailable",
                "Couldn't start its chat: its working folder can't be opened.",
            ),
            (
                "workspace_root_unset",
                "Couldn't start its chat: the workspace has no folder yet.",
            ),
            (
                "workspace_root_not_approved",
                "Couldn't start its chat: the workspace's folder isn't approved yet.",
            ),
            (
                "workspace_root_not_on_this_computer",
                "Couldn't start its chat: the workspace's folder isn't on this computer.",
            ),
            ("future_code", "Couldn't start its chat (future_code)."),
        ]
        .into_iter()
        .zip([
            "hire_first_message_unsent",
            "hire_chat_not_started",
            "hire_model_not_offered",
            "hire_folder_missing",
            "hire_folder_not_approved",
            "hire_folder_left_project",
            "hire_program_unreachable",
            "hire_program_busy",
            "hire_program_too_old",
            "hire_program_too_old",
            "hire_persona_not_ready",
            "hire_own_folder_unavailable",
            "hire_workspace_without_folder",
            "hire_workspace_folder_not_approved",
            "hire_workspace_folder_elsewhere",
            "hire_chat_not_started",
        ]) {
            for retrying in [false, true] {
                let program = expected_cause
                    .starts_with("hire_program_")
                    .then_some("opencode");
                let advice = match (code, retrying) {
                    ("model_not_offered", true) => "CortexKit tries again by itself. If the model is gone for good, retire this Fonso and hire it with another one.",
                    ("runner_unsupported" | "harness_not_supported", false) => "Update it, then retire this Fonso and hire it again.",
                    (_, true) => "CortexKit tries again by itself.",
                    (_, false) => "Retire this Fonso and hire it again.",
                };
                let mut actual = value(&CatalogHireStartStatus::StartFailed {
                    failure: HireFailure {
                        code: code.into(),
                        detail: None,
                    },
                    retrying,
                    harness: program.map(str::to_owned),
                });
                let causes = actual.as_object_mut().unwrap().remove("causes").unwrap();
                assert_eq!(causes[0]["code"], expected_cause, "{code}");
                let mut facts = json!({"again": if retrying { "by_itself" } else { "no" }});
                if let Some(program) = program {
                    facts["program"] = json!({"id":program});
                }
                assert_eq!(causes[0]["values"], facts);
                assert_eq!(
                    actual,
                    json!({"state":"failed", "code":code, "retrying":retrying,
                    "text":format!("{reason} {advice}")}),
                    "{code}: retrying={retrying}"
                );
            }
        }
    }

    fn text(code: &str, detail: Option<&str>, retrying: bool) -> Value {
        value(&CatalogHireStartStatus::StartFailed {
            failure: HireFailure {
                code: code.into(),
                detail: detail.map(str::to_owned),
            },
            retrying,
            harness: None,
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
