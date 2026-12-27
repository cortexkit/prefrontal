//! The cause codes Prefrontal publishes for apps.

pub use cortexkit_causes::{Cause, CauseList, Causes, MAX_CAUSES};
use cortexkit_causes::{StaticCauseDefinition, StaticCauseList};

fn make(definition: StaticCauseDefinition) -> Cause {
    Cause::new(definition.code, definition.group)
}

macro_rules! define_cause {
    ($definition:ident, $constructor:ident, $group:literal, $about:literal) => {
        pub const $definition: cortexkit_causes::StaticCauseDefinition =
            cortexkit_causes::StaticCauseDefinition::new(stringify!($constructor), $group, $about);

        pub fn $constructor() -> cortexkit_causes::Cause {
            super::make($definition)
        }
    };
}

pub mod health;
pub mod hire;
pub mod import;
pub mod switch;
pub mod task;
pub mod turn;

pub const LIST: StaticCauseList = StaticCauseList::new(
    crate::MODULE_ID,
    &[
        health::AUTOMATION_CONFLICT,
        health::BACKGROUND_WORK_FAILING,
        health::BUS_UNREACHABLE,
        health::CHAT_STATE_UNREADABLE,
        health::DATA_CHECK_UNFINISHED,
        health::FINISHED_WORK_WAITING,
        health::HEALTH_OUTDATED,
        hire::HIRE_CHAT_NOT_STARTED,
        hire::HIRE_FIRST_MESSAGE_UNSENT,
        hire::HIRE_FOLDER_LEFT_PROJECT,
        hire::HIRE_FOLDER_MISSING,
        hire::HIRE_FOLDER_NOT_APPROVED,
        hire::HIRE_MODEL_NOT_OFFERED,
        hire::HIRE_OWN_FOLDER_UNAVAILABLE,
        hire::HIRE_PERSONA_NOT_READY,
        hire::HIRE_PROGRAM_BUSY,
        hire::HIRE_PROGRAM_TOO_OLD,
        hire::HIRE_PROGRAM_UNREACHABLE,
        hire::HIRE_WORKSPACE_FOLDER_ELSEWHERE,
        hire::HIRE_WORKSPACE_FOLDER_NOT_APPROVED,
        hire::HIRE_WORKSPACE_WITHOUT_FOLDER,
        import::IMPORT_CHAT_TOO_NEW,
        import::IMPORT_CHAT_UNREADABLE,
        import::IMPORT_COPY_CHANGED,
        import::IMPORT_MAIN_FONSO_GONE,
        import::IMPORT_NOT_ENOUGH_SPACE,
        import::IMPORT_OLD_FOLDER,
        import::IMPORT_PERSONA_MISSING,
        import::IMPORT_PERSONA_NEEDS_CHOICES,
        import::IMPORT_PERSONA_NOT_INSTALLED,
        import::IMPORT_PERSONA_REFUSED,
        import::IMPORT_PROGRAM_MISSING,
        import::IMPORT_PROJECT_MEMORIES_STOPPED,
        import::IMPORT_PUBLISHER_UNCONFIRMED,
        import::IMPORT_STOPPED,
        import::IMPORT_STOPPED_EARLY,
        import::IMPORT_STOPPED_FOR_GOOD,
        import::IMPORT_SUMMARIES_STOPPED,
        import::IMPORT_UNDO_HISTORY_STOPPED,
        import::IMPORT_WAITS_FOR_MAIN_FONSO,
        health::INTERNAL_FAULT,
        health::MESSAGES_WAITING,
        task::NO_ACCOUNT_USABLE,
        task::NO_MODEL_AVAILABLE,
        task::NO_MODEL_FITS,
        task::NO_MODEL_FREE,
        task::NO_PROGRAM_FITS,
        health::NO_PROGRAM_FOR_MESSAGES,
        health::OWN_STORE_DAMAGED,
        health::OWN_STORE_IN_USE,
        health::OWN_STORE_UNREADABLE,
        health::PERMISSION_ANSWERS_SLOW,
        health::RECORDS_SKIPPED,
        health::REQUEST_SLOW,
        health::ROOM_MESSAGES_STUCK,
        health::SERVICE_RECONNECTING,
        health::SHARED_ROOMS_UNREACHABLE,
        health::STARTS_FAILED,
        switch::SWITCH_CHECK_STALLED,
        switch::SWITCH_PART_NOT_UNDERSTOOD,
        switch::SWITCH_PART_REFUSED,
        switch::SWITCH_PART_SILENT,
        switch::SWITCH_SAVING_STALLED,
        switch::SWITCH_STOPPED,
        switch::SWITCH_SUMMARY_STALLED,
        switch::SWITCH_TURN_PAUSED,
        switch::SWITCH_TURN_TOO_LONG,
        switch::SWITCH_TURN_WAITS_FOR_LIMIT,
        switch::SWITCH_TURN_WAITS_FOR_SIGN_IN,
        switch::SWITCH_TURN_WAITS_FOR_SPENDING,
        task::TASK_ACCOUNT_USED_UP,
        task::TASK_CHANGED_AT_START,
        task::TASK_COST_CHANGED,
        task::TASK_ENDED_WITHOUT_RESULT,
        task::TASK_FAILED,
        task::TASK_FILES_NOT_COPIED,
        task::TASK_FOLDER_FAILED,
        health::TASK_FOLDER_UNSAVED,
        task::TASK_NEVER_ANSWERED,
        task::TASK_NEVER_STARTED,
        task::TASK_NEXT_MESSAGE_LOST,
        task::TASK_PROGRAM_UNREACHABLE,
        task::TASK_REFUSED_BY_PROGRAM,
        task::TASK_REFUSED_BY_PROVIDER,
        task::TASK_RUN_FAILED,
        task::TASK_STAYED_PAUSED,
        task::TASK_STOPPED_FROM_OUTSIDE,
        task::TASK_WENT_ON_ELSEWHERE,
        turn::TURN_FAILED,
        health::UPDATES_WAITING,
        health::WAKE_FONSOS,
        health::WAKEUPS_STUCK,
        health::WORK_RECORDS_DIFFER,
    ],
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn causes_list_matches_the_reviewed_contract() {
        let reviewed: CauseList = serde_json::from_str(include_str!(
            "../../../../test-vectors/causes-prefrontal-v1/causes.json"
        ))
        .unwrap();
        let list = LIST.to_list();
        list.check().unwrap();
        assert_eq!(list, reviewed);
    }
}
