use std::sync::OnceLock;

use prefrontal_core::causes::{Cause, CauseList, Causes, LIST, MAX_CAUSES};
use serde_json::{json, Value};

/// A bad localization entry must not break the answer it describes.
pub fn for_answer(entries: impl IntoIterator<Item = Cause>) -> Option<Causes> {
    static DECLARED: OnceLock<CauseList> = OnceLock::new();
    let list = DECLARED.get_or_init(|| LIST.to_list());
    let entries = entries
        .into_iter()
        .filter(|entry| {
            let error = list
                .allows(entry)
                .err()
                .map(|error| error.to_string())
                .or_else(|| entry.check().err().map(|error| error.to_string()));
            if let Some(error) = error {
                crate::log_throttle::throttled!(warn, "answer.invalid_cause", entry.code;
                    code = %entry.code, %error, "Leaving an invalid cause out of an answer");
                false
            } else {
                true
            }
        })
        .take(MAX_CAUSES)
        .collect();
    Causes::new(entries).ok()
}

pub fn add_to(answer: &mut Value, entries: impl IntoIterator<Item = Cause>) {
    if let Some(object) = answer.as_object_mut() {
        if let Some(causes) = for_answer(entries) {
            object.insert("causes".into(), json!(causes));
        }
    }
}

/// Distinct health findings, in report order. A finding that replaces the
/// summary takes priority over all previous findings.
#[derive(Clone, Debug, Default)]
pub struct HealthCauses(Vec<Cause>);

impl HealthCauses {
    pub fn push(&mut self, cause: Cause) {
        if self.0.len() < MAX_CAUSES && !self.0.iter().any(|entry| entry.code == cause.code) {
            self.0.push(cause);
        }
    }

    pub fn prioritize(&mut self, cause: Cause) {
        self.0.retain(|entry| entry.code != cause.code);
        self.0.insert(0, cause);
        self.0.truncate(MAX_CAUSES);
    }

    pub fn extend(&mut self, other: Self) {
        for cause in other.0 {
            self.push(cause);
        }
    }

    pub fn for_answer(self) -> Option<Causes> {
        for_answer(self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::causes::{task::task_failed, turn::turn_failed};

    #[test]
    fn causes_with_invalid_values_do_not_change_the_answer() {
        let expected = json!({"code":"request_invalid", "message":"The last request failed."});
        let mut answer = expected.clone();
        add_to(&mut answer, [turn_failed(u64::MAX)]);
        assert_eq!(answer, expected);

        let mut scalar = json!("A non-object answer");
        add_to(&mut scalar, [task_failed()]);
        assert_eq!(scalar, "A non-object answer");

        add_to(&mut answer, [turn_failed(u64::MAX), task_failed()]);
        assert_eq!(
            answer.as_object_mut().unwrap().remove("causes"),
            Some(json!([
                {"code":"task_failed", "group":"other"}
            ]))
        );
        assert_eq!(answer, expected);
    }

    #[test]
    fn causes_keep_eight_distinct_health_findings_in_summary_order() {
        use prefrontal_core::causes::health::*;

        let mut findings = HealthCauses::default();
        for cause in [
            own_store_unreadable(),
            request_slow(),
            task_folder_unsaved(),
            automation_conflict(None),
            automation_conflict(None),
            chat_state_unreadable(),
            bus_unreachable(),
            bus_unreachable(),
            messages_waiting(),
            records_skipped(),
        ] {
            findings.push(cause);
        }
        findings.prioritize(internal_fault());
        assert_eq!(
            findings
                .for_answer()
                .unwrap()
                .into_iter()
                .map(|c| c.code)
                .collect::<Vec<_>>(),
            [
                "internal_fault",
                "own_store_unreadable",
                "request_slow",
                "task_folder_unsaved",
                "automation_conflict",
                "chat_state_unreadable",
                "bus_unreachable",
                "messages_waiting"
            ]
        );
    }
}
