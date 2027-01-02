//! The cause codes Prefrontal publishes for apps.

use cortexkit_causes::StaticCauseList;
pub use cortexkit_causes::{Cause, CauseList, Causes, Started, StaticCauseDefinition, MAX_CAUSES};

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

pub mod folder_follow;
pub mod health;
pub mod hire;
pub mod import;
pub mod moves;
pub mod phrases;
pub mod refusals;
pub mod restore;
pub mod switch;
pub mod task;
pub mod turn;

pub const LIST: StaticCauseList = StaticCauseList::new(
    crate::MODULE_ID,
    &[
        refusals::questions::ANSWER_EMPTY,
        refusals::questions::ANSWER_WITHOUT_PICTURES,
        refusals::personas::APP_MIXES_UP_SKILLS,
        refusals::requests::APP_REPEATED_WRONGLY,
        refusals::programs::APP_TOO_OLD_FOR_CHANGE,
        refusals::questions::ASKER_GONE,
        refusals::automations::AUTOMATION_BEING_SET_UP,
        refusals::automations::AUTOMATION_CHANGE_OPEN,
        health::AUTOMATION_CONFLICT,
        refusals::automations::AUTOMATION_NEEDS_OWN_CHANGE,
        refusals::automations::AUTOMATION_NOT_INSTALLED,
        refusals::automations::AUTOMATION_NOT_POSSIBLE_HERE,
        refusals::automations::AUTOMATION_REFUSED,
        health::BACKGROUND_WORK_FAILING,
        health::BUS_UNREACHABLE,
        refusals::requests::CHANGE_NOT_CONFIRMED,
        refusals::requests::CHANGE_NOT_MADE,
        refusals::requests::CHANGE_UNKNOWN,
        refusals::imports::CHAT_ALREADY_HERE,
        refusals::programs::CHAT_MODULE_UNUSABLE,
        folder_follow::CHAT_MOVING,
        folder_follow::CHAT_PROGRAM_NOT_RUNNING,
        folder_follow::CHAT_PROGRAM_TOO_OLD,
        health::CHAT_STATE_UNREADABLE,
        refusals::fonsos::CHAT_WAS_REPLACED,
        refusals::requests::COMPUTER_STARTS_NOTHING,
        refusals::requests::CONFIRMATION_NOT_READY,
        health::DATA_CHECK_UNFINISHED,
        refusals::requests::DELIVERY_NOT_POSSIBLE,
        refusals::requests::FILE_CHANGED_MEANWHILE,
        refusals::requests::FILE_NOT_PICTURE,
        refusals::imports::FILE_TOO_LARGE,
        health::FINISHED_WORK_WAITING,
        refusals::requests::FIRST_MESSAGE_UNKNOWN,
        refusals::projects::FOLDER_NOT_APPROVED,
        refusals::projects::FOLDER_NOT_FOUND,
        refusals::projects::FOLDER_NOT_READABLE,
        refusals::projects::FOLDER_TOO_BROAD,
        restore::FONSO_ADMISSION_WAIT,
        refusals::fonsos::FONSO_ARCHIVED,
        refusals::fonsos::FONSO_DATA_MOVING,
        refusals::fonsos::FONSO_GONE,
        refusals::fonsos::FONSO_HAS_REPORTS,
        refusals::fonsos::FONSO_MOVED_AWAY,
        refusals::fonsos::FONSO_MOVING,
        restore::FONSO_NOT_MADE_HERE,
        refusals::fonsos::FONSO_ON_OTHER_COMPUTER,
        refusals::fonsos::FONSO_STILL_STARTING,
        refusals::questions::FORM_INCOMPLETE,
        health::HEALTH_OUTDATED,
        hire::HIRE_CHAT_NOT_STARTED,
        refusals::fonsos::HIRE_CHOICES_OPEN,
        hire::HIRE_FIRST_MESSAGE_UNSENT,
        hire::HIRE_FOLDER_LEFT_PROJECT,
        hire::HIRE_FOLDER_MISSING,
        hire::HIRE_FOLDER_NOT_APPROVED,
        refusals::fonsos::HIRE_INSTALL_CHANGED,
        refusals::fonsos::HIRE_INSTALL_EXPIRED,
        refusals::fonsos::HIRE_INSTALL_REFUSED,
        hire::HIRE_MODEL_NOT_OFFERED,
        hire::HIRE_OWN_FOLDER_UNAVAILABLE,
        refusals::fonsos::HIRE_PERSONA_CHANGED,
        refusals::fonsos::HIRE_PERSONA_NOT_ALLOWED,
        hire::HIRE_PERSONA_NOT_READY,
        refusals::fonsos::HIRE_PLACE_NOT_POSSIBLE,
        hire::HIRE_PROGRAM_BUSY,
        hire::HIRE_PROGRAM_TOO_OLD,
        hire::HIRE_PROGRAM_UNREACHABLE,
        refusals::fonsos::HIRE_PROPOSAL_CLOSED,
        refusals::fonsos::HIRE_PUBLISHER_UNCONFIRMED,
        hire::HIRE_WORKSPACE_FOLDER_ELSEWHERE,
        hire::HIRE_WORKSPACE_FOLDER_NOT_APPROVED,
        hire::HIRE_WORKSPACE_WITHOUT_FOLDER,
        refusals::imports::IMPORT_CANNOT_REPEAT,
        import::IMPORT_CHAT_TOO_NEW,
        import::IMPORT_CHAT_UNREADABLE,
        import::IMPORT_COPY_CHANGED,
        refusals::imports::IMPORT_GONE,
        import::IMPORT_MAIN_FONSO_GONE,
        import::IMPORT_MODEL_NOT_USABLE,
        import::IMPORT_NOT_ENOUGH_SPACE,
        refusals::imports::IMPORT_NOT_STOPPED,
        import::IMPORT_OLD_FOLDER,
        import::IMPORT_PERSONA_MISSING,
        import::IMPORT_PERSONA_NEEDS_CHOICES,
        import::IMPORT_PERSONA_NOT_INSTALLED,
        import::IMPORT_PERSONA_REFUSED,
        import::IMPORT_PROGRAM_MISSING,
        import::IMPORT_PROJECT_MEMORIES_STOPPED,
        import::IMPORT_PUBLISHER_UNCONFIRMED,
        refusals::imports::IMPORT_RUNNING,
        import::IMPORT_STOPPED,
        import::IMPORT_STOPPED_EARLY,
        import::IMPORT_STOPPED_FOR_GOOD,
        import::IMPORT_SUMMARIES_STOPPED,
        import::IMPORT_UNDO_HISTORY_STOPPED,
        import::IMPORT_WAITS_FOR_MAIN_FONSO,
        health::INTERNAL_FAULT,
        refusals::personas::ITEM_NOT_AVAILABLE,
        refusals::rooms::MEETING_NOT_STARTED,
        health::MESSAGES_WAITING,
        refusals::fonsos::MODEL_NOT_OFFERED,
        moves::MOVE_PART_MISSING,
        refusals::personas::NEEDED_BY_PERSONA,
        task::NO_ACCOUNT_USABLE,
        task::NO_MODEL_AVAILABLE,
        task::NO_MODEL_FITS,
        task::NO_MODEL_FREE,
        task::NO_PROGRAM_FITS,
        health::NO_PROGRAM_FOR_MESSAGES,
        refusals::programs::OLDER_MESSAGES_CANNOT_MOVE_NOW,
        refusals::programs::OLDER_MESSAGES_DAMAGED,
        refusals::programs::OLDER_MESSAGES_NEED_SUMMARY,
        refusals::programs::OLDER_MESSAGES_NEED_UPDATE,
        refusals::programs::OLDER_MESSAGES_NOT_READABLE_THERE,
        refusals::programs::OLDER_MESSAGES_NOT_READY,
        refusals::requests::ONLY_FROM_YOUR_APPS,
        refusals::requests::OTHER_COMPUTERS_TOO_OLD,
        health::OWN_STORE_DAMAGED,
        health::OWN_STORE_IN_USE,
        health::OWN_STORE_UNREADABLE,
        health::PERMISSION_ANSWERS_SLOW,
        refusals::personas::PERSONA_BASE_NOT_POSSIBLE,
        refusals::personas::PERSONA_EDITED_MEANWHILE,
        refusals::personas::PERSONA_IN_MOVE,
        refusals::personas::PERSONA_IN_USE,
        refusals::personas::PERSONA_NAME_TAKEN,
        refusals::personas::PERSONA_NEEDED_FOR_SESSIONS,
        refusals::personas::PERSONA_NOT_INSTALLED,
        refusals::personas::PERSONA_NOT_TAKEN_YET,
        refusals::personas::PERSONA_ONLY_FOR_FONSOS,
        refusals::personas::PERSONA_OPTION_FIXED,
        refusals::personas::PERSONA_OPTION_TAKEN,
        refusals::personas::PERSONA_PART_MISSING,
        refusals::personas::PERSONA_TEXT_HAS_ERRORS,
        refusals::personas::PERSONA_TOO_MANY_LAYERS,
        refusals::questions::PLAN_BEING_REVIEWED,
        refusals::personas::PLUGINS_UNREAD,
        refusals::programs::PROGRAM_ALREADY_USED,
        refusals::programs::PROGRAM_CANNOT_HOST,
        refusals::programs::PROGRAM_CHANGE_GONE,
        refusals::programs::PROGRAM_CHANGE_NEEDS_PART,
        refusals::programs::PROGRAM_CHANGE_PAST_STOP,
        refusals::programs::PROGRAM_CHANGE_RUNNING,
        refusals::programs::PROGRAM_CHANGE_UNCHECKED,
        refusals::programs::PROGRAM_KEEPS_MODEL,
        refusals::programs::PROGRAM_NOT_READY,
        refusals::projects::PROJECT_FOLDER_CHANGING,
        refusals::projects::PROJECT_FOLDER_NOT_HERE,
        refusals::projects::PROJECT_GETS_FONSO,
        refusals::projects::PROJECT_HAS_FONSO,
        refusals::projects::PROJECT_HAS_UNFINISHED_HIRE,
        refusals::projects::PROJECT_UNKNOWN_HERE,
        refusals::projects::PROJECT_WITHOUT_FOLDER,
        refusals::projects::PROJECT_WITHOUT_FONSO,
        refusals::requests::PROJECTS_UNREADABLE,
        refusals::fonsos::PURPOSE_MISSING,
        refusals::fonsos::PURPOSE_TOO_LONG,
        refusals::questions::QUESTION_ANSWERED,
        refusals::questions::QUESTION_CHANGED,
        refusals::questions::QUESTION_CLOSED,
        refusals::questions::QUESTION_GONE,
        refusals::questions::QUESTION_NOT_SAVED,
        refusals::questions::QUESTION_NOT_YOURS,
        refusals::questions::QUESTION_WAITS_FOR_FONSO,
        refusals::fonsos::REASON_MISSING,
        refusals::requests::RECORDS_NOT_READABLE_NOW,
        health::RECORDS_SKIPPED,
        refusals::personas::RELEASE_DETAILS_WRONG,
        refusals::personas::RELEASE_HAS_LOCAL_SKILLS,
        refusals::personas::RELEASE_NEEDS_CATALOG_BASE,
        refusals::personas::RELEASE_NOT_WRITTEN,
        refusals::personas::RELEASE_RUNNING,
        refusals::personas::RELEASE_VERSION_TAKEN,
        refusals::personas::RELEASE_WITHOUT_CHANGES,
        refusals::requests::REPORTS_IN_A_CIRCLE,
        refusals::fonsos::REPORTS_TO_NEEDS_UPDATE,
        refusals::fonsos::REPORTS_TO_NOT_POSSIBLE,
        health::REQUEST_SLOW,
        restore::RESTORE_CUT_OFF,
        refusals::questions::REVIEW_GONE,
        refusals::questions::REVIEW_NOTE_TOO_LONG,
        refusals::rooms::ROOM_BEING_CREATED,
        refusals::rooms::ROOM_BEING_REPAIRED,
        refusals::rooms::ROOM_BUSY,
        refusals::rooms::ROOM_BY_INVITATION,
        refusals::rooms::ROOM_CANNOT_BE_REPAIRED,
        refusals::rooms::ROOM_CHANGE_UNSAVED,
        refusals::rooms::ROOM_CLOSED,
        refusals::rooms::ROOM_DAMAGED,
        refusals::rooms::ROOM_ENTERED_ALREADY,
        refusals::rooms::ROOM_FONSO_ALREADY_IN,
        refusals::rooms::ROOM_FONSO_HAS_NO_CHAT,
        refusals::rooms::ROOM_FONSO_NOT_IN,
        refusals::rooms::ROOM_FONSO_PLACE_UNKNOWN,
        refusals::rooms::ROOM_GONE,
        refusals::rooms::ROOM_MEMBER_STAYS,
        refusals::rooms::ROOM_MEMBERS_ONLY_HERE,
        health::ROOM_MESSAGES_STUCK,
        refusals::rooms::ROOM_NOT_DAMAGED,
        refusals::rooms::ROOM_NOT_MEMBER,
        refusals::rooms::ROOM_ONLY_ON_THIS_COMPUTER,
        refusals::rooms::ROOM_POST_TOO_LONG,
        refusals::rooms::ROOM_POSTS_TOO_FAST,
        refusals::rooms::ROOM_REPAIR_UNSAVED,
        refusals::rooms::ROOM_SUMMARY_TOO_LONG,
        refusals::rooms::ROOM_TITLE_MISSING,
        refusals::rooms::ROOM_TITLE_TOO_LONG,
        refusals::rooms::ROOMS_NOT_CONNECTED,
        health::SERVICE_RECONNECTING,
        refusals::fonsos::SESSION_CANNOT_GO_ON,
        refusals::fonsos::SESSION_DELETED_LATER,
        refusals::fonsos::SESSION_GONE,
        refusals::fonsos::SESSION_STARTS_WITH_TEXT,
        refusals::requests::SETTINGS_CHANGED_MEANWHILE,
        health::SHARED_ROOMS_UNREACHABLE,
        refusals::personas::SKILL_UNREADABLE,
        refusals::programs::SPENDING_NOT_CHECKED,
        refusals::programs::SPENDING_UNSETTLED,
        health::STARTS_FAILED,
        switch::SWITCH_CHECK_STALLED,
        switch::SWITCH_NOT_ENOUGH_SPACE,
        switch::SWITCH_PART_NOT_UNDERSTOOD,
        switch::SWITCH_PART_REFUSED,
        switch::SWITCH_PART_SILENT,
        switch::SWITCH_SAVING_STALLED,
        switch::SWITCH_STOPPED,
        switch::SWITCH_SUMMARY_SPEND_LIMIT,
        switch::SWITCH_SUMMARY_STALLED,
        switch::SWITCH_TURN_PAUSED,
        switch::SWITCH_TURN_TOO_LONG,
        switch::SWITCH_TURN_WAITS_FOR_LIMIT,
        switch::SWITCH_TURN_WAITS_FOR_SIGN_IN,
        switch::SWITCH_TURN_WAITS_FOR_SPENDING,
        task::TASK_ACCOUNT_USED_UP,
        task::TASK_CHANGED_AT_START,
        task::TASK_COST_CHANGED,
        task::TASK_COST_DECLINED,
        task::TASK_ENDED_WITHOUT_RESULT,
        task::TASK_FAILED,
        task::TASK_FILES_NOT_COPIED,
        task::TASK_FOLDER_FAILED,
        health::TASK_FOLDER_UNSAVED,
        task::TASK_GOES_ON_WITHOUT_EXTRA_COST,
        task::TASK_NEVER_ANSWERED,
        task::TASK_NEVER_STARTED,
        task::TASK_NEXT_MESSAGE_LOST,
        task::TASK_PROGRAM_TOO_OLD,
        task::TASK_PROGRAM_UNREACHABLE,
        task::TASK_REFUSED_BY_PROGRAM,
        task::TASK_REFUSED_BY_PROVIDER,
        task::TASK_RUN_FAILED,
        task::TASK_STAYED_PAUSED,
        task::TASK_STOPPED_FROM_OUTSIDE,
        task::TASK_WAITS_FOR_MODEL,
        task::TASK_WENT_ON_ELSEWHERE,
        refusals::requests::TIME_ALREADY_OVER,
        refusals::imports::TOO_MANY_CHATS,
        refusals::personas::TOO_MANY_SKILLS_AT_HAND,
        refusals::personas::TOOLS_WITH_SAME_NAME,
        turn::TURN_FAILED,
        folder_follow::TURN_RUNNING,
        health::UPDATES_WAITING,
        refusals::imports::UPLOAD_DAMAGED,
        refusals::imports::UPLOAD_GONE,
        restore::WAKE_FONSOS,
        health::WAKEUPS_STUCK,
        health::WORK_RECORDS_DIFFER,
        folder_follow::WORK_RUNNING,
        refusals::workers::WORKER_ENDED,
        refusals::workers::WORKER_GONE,
        refusals::workers::WORKER_PART_OF_PLAN,
        refusals::workers::WORKER_WAITS_FOR_FONSO,
        refusals::workers::WORKER_WITHOUT_PAUSE,
    ],
);

pub fn list() -> CauseList {
    LIST.to_list_with_phrases(phrases::LIST)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `--causes` prints the reviewed file, byte for byte: the packaging step ships that
    /// file beside the program and refuses a program that prints anything else.
    #[test]
    fn causes_list_matches_the_reviewed_contract() {
        let reviewed = include_str!("../../../../test-vectors/causes-prefrontal-v1/causes.json");
        let list = list();
        list.check().unwrap();
        assert!(
            list.to_json() == reviewed,
            "the cause list differs from the reviewed file"
        );
        let mut phrases: serde_json::Value =
            serde_json::from_str(include_str!("phrases/phrases.json")).unwrap();
        let expected = phrases["phrases"].as_array_mut().unwrap();
        // The printer sorts by name; the source file of the phrases keeps its own order.
        expected.sort_by(|a, b| a["code"].as_str().cmp(&b["code"].as_str()));
        for phrase in expected.iter_mut() {
            if let Some(values) = phrase
                .get_mut("values")
                .and_then(serde_json::Value::as_array_mut)
            {
                values.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            }
        }
        let printed: serde_json::Value = serde_json::from_str(reviewed).unwrap();
        assert_eq!(printed["phrases"], phrases["phrases"]);
    }
}
