//! Representative notice facts for the app and push fixtures.

use super::*;

pub const NOW: i64 = 1_798_365_600_000;
pub const SINCE: u64 = NOW as u64 - 600_000;
pub const NEXT: u64 = NOW as u64 + 600_000;

pub fn fonso() -> Thing {
    Thing::new("head-a", "Mara")
}

pub fn module() -> Thing {
    Thing::new("key-guard", "Key Guard")
}

pub fn names() -> Names {
    Names::new(["Mara", "Sable", "Wren"], 7)
}

pub fn wait(count: u64) -> RoomWait {
    RoomWait {
        count,
        since: SINCE,
        next: NEXT,
        now: NOW,
    }
}

pub fn limit(period: LimitPeriod, covers: LimitCovers) -> SpendLimitFacts {
    SpendLimitFacts {
        limit: Money::dollars(5_000_000_000),
        used: Money::dollars(3_900_000_000),
        resets: NEXT,
        now: NOW,
        period,
        covers,
    }
}

pub(super) fn change_given_up(reason: ChangeStop) -> UserNoticeContent {
    ChangeGivenUp {
        fonso: fonso(),
        from: Thing::new("opencode2", "OpenCode 2"),
        to: new_program(),
        reason,
    }
    .content()
}

fn new_program() -> Thing {
    Thing::new("claude-code", "Claude Code")
}

pub(super) fn other_computer() -> Thing {
    Thing::new("computer-b", "Laptop")
}

pub fn room_notice_cases() -> Vec<(&'static str, UserNoticeContent)> {
    use RoomRepairWhy::*;

    let room = "Design review";
    let repair = |repair: RoomRepairNotice| repair.for_room(room).content();
    vec![
        ("only-here", repair(RoomRepairNotice::OnlyHere)),
        (
            "copy-removed",
            repair(RoomRepairNotice::Removed(Incomplete)),
        ),
        (
            "still-damaged",
            repair(RoomRepairNotice::StillDamaged {
                why: Gap,
                carried: false,
            }),
        ),
        (
            "partly-rebuilt",
            repair(RoomRepairNotice::PartlyRebuilt {
                why: Unreadable,
                carried: true,
                back: 1_234,
                before: Some(2_345),
            }),
        ),
        (
            "partly-rebuilt-before-unknown",
            repair(RoomRepairNotice::PartlyRebuilt {
                why: NotReceived,
                carried: false,
                back: 1,
                before: None,
            }),
        ),
        ("rebuilt", repair(RoomRepairNotice::Rebuilt)),
        ("identity", RoomIncidentNotice::Identity.content()),
        ("not-allowed", RoomIncidentNotice::NotAllowed.content()),
        ("stuck", RoomIncidentNotice::Stuck.content()),
        (
            "holds-posts",
            RoomIncidentNotice::HoldsPosts(room.into()).content(),
        ),
        (
            "damaged",
            RoomIncidentNotice::Damaged(room.into()).content(),
        ),
        (
            "gets-nothing",
            RoomIncidentNotice::GetsNothing(room.into()).content(),
        ),
    ]
}

pub fn notice_cases() -> Vec<(&'static str, UserNoticeContent)> {
    let refusal = Some("The runner is shutting down.");
    let stopped = ModuleGoneHow::Stopped;
    let removed = ModuleGoneHow::Removed;
    vec![
        (
            "chat-module-gone",
            ChatModuleGone {
                module: module(),
                how: stopped,
            }
            .content(),
        ),
        (
            "chat-module-gone-needed",
            ChatModuleGoneNeeded {
                module: module(),
                how: removed,
                fonsos: Some(names()),
            }
            .content(),
        ),
        (
            "fonso-persona-missing",
            FonsoPersonaMissing { fonso: fonso() }.content(),
        ),
        (
            "fonso-admission-waits",
            super::system::admission_wait("residence_pending", &names()),
        ),
        (
            "fonso-newest-chat-goes-on",
            FonsoNewestChat {
                fonso: fonso(),
                state: "goes_on",
            }
            .content(),
        ),
        (
            "fonso-newest-chat-not-yet",
            FonsoNewestChat {
                fonso: fonso(),
                state: "not_yet",
            }
            .content(),
        ),
        (
            "fonso-newest-chat-not-found",
            FonsoNewestChat {
                fonso: fonso(),
                state: "not_found",
            }
            .content(),
        ),
        (
            "fonso-newest-chat-not-known",
            FonsoNewestChat {
                fonso: fonso(),
                state: "not_known",
            }
            .content(),
        ),
        (
            "fonso-newest-chat-newer-gone",
            FonsoNewestChat {
                fonso: fonso(),
                state: "newer_gone",
            }
            .content(),
        ),
        (
            "fonso-chat-missing",
            super::system::admission_wait("restored_chat_missing", &names()),
        ),
        (
            "fonso-chat-not-started",
            FonsoChatNotStarted {
                fonso: fonso(),
                outside: refusal,
            }
            .content(),
        ),
        (
            "fonso-chat-refuses-messages",
            FonsoChatRefusesMessages {
                fonso: fonso(),
                waiting: 2,
                outside: refusal,
            }
            .content(),
        ),
        (
            "fonso-files-kept",
            FonsoFilesKept {
                fonso: fonso(),
                folder: "/workspace/example".into(),
            }
            .content(),
        ),
        (
            "fonso-files-not-archived",
            FonsoFilesNotCarried {
                fonso: fonso(),
                folder: Some("/workspace/example".into()),
                archive: true,
                omissions: None,
            }
            .content(),
        ),
        (
            "fonso-files-not-written",
            FonsoFilesNotCarried {
                fonso: fonso(),
                folder: None,
                archive: false,
                omissions: Some(crate::agent_move::FileOmissions {
                    count: 2,
                    names: vec!["draft: one.md".into(), "aux.txt".into()],
                }),
            }
            .content(),
        ),
        (
            "fonso-files-some-not-archived",
            FonsoFilesNotCarried {
                fonso: fonso(),
                folder: Some("/workspace/example".into()),
                archive: true,
                omissions: Some(crate::agent_move::FileOmissions {
                    count: 1,
                    names: vec!["clip.mov".into()],
                }),
            }
            .content(),
        ),
        (
            "fonso-files-some-stayed",
            FonsoFilesNotCarried {
                fonso: fonso(),
                folder: Some("/workspace/example".into()),
                archive: false,
                omissions: Some(crate::agent_move::FileOmissions {
                    count: 7,
                    names: vec![
                        "a.bin".into(),
                        "b.bin".into(),
                        "c.bin".into(),
                        "d.bin".into(),
                        "e.bin".into(),
                    ],
                }),
            }
            .content(),
        ),
        (
            "fonso-files-stayed",
            FonsoFilesStayed {
                fonso: fonso(),
                folder: "/workspace/example".into(),
            }
            .content(),
        ),
        (
            "fonso-folder-not-approved",
            FonsoFolderNotApproved {
                fonso: fonso(),
                waiting: 2,
            }
            .content(),
        ),
        (
            "fonso-gets-no-messages",
            FonsoGetsNoMessages {
                fonso: fonso(),
                waiting: 2,
                outside: refusal,
            }
            .content(),
        ),
        (
            "fonso-messages-on-hold",
            FonsoMessagesOnHold {
                fonso: fonso(),
                waiting: 2,
                outside: refusal,
            }
            .content(),
        ),
        (
            "fonso-needs-sign-in",
            FonsoNeedsSignIn {
                fonso: fonso(),
                provider: Thing::new("openai", "OpenAI"),
            }
            .content(),
        ),
        (
            "fonso-needs-spending-check",
            FonsoNeedsSpendingCheck(fonso()).content(),
        ),
        (
            "fonso-chat-takes-no-changes",
            FonsoChatTakesNoChanges(fonso()).content(),
        ),
        ("fonso-runs-again", FonsoRunsAgain(fonso()).content()),
        (
            "fonso-turns-fail",
            FonsoTurnsFail {
                fonso: fonso(),
                count: 3,
                since: SINCE,
                now: NOW,
                reason: TurnFailure::Program {
                    code: "fixture-error",
                    message: "The provider did not answer.",
                },
            }
            .content(),
        ),
        (
            "fonso-waits-for-answer",
            FonsoWaitsForAnswer {
                fonso: fonso(),
                waited: 60_000,
                question: "Can I ship {this}?".into(),
            }
            .content(),
        ),
        (
            "fonso-waits-for-module",
            FonsoWaitsForModule {
                fonso: fonso(),
                module: module(),
            }
            .content(),
        ),
        (
            "fonso-without-account",
            FonsoWithoutAccount(fonso()).content(),
        ),
        (
            "fonsos-reported-elsewhere",
            FonsosReportedElsewhere.content(),
        ),
        (
            "import-brought-nothing",
            ImportBroughtNothing {
                chats: 3,
                projects_failed: 1,
                retry: true,
            }
            .content(),
        ),
        ("import-finished", ImportFinished { chats: 3 }.content()),
        (
            "import-finished-projects-alone",
            ImportFinished { chats: 0 }.content(),
        ),
        (
            "import-finished-in-part",
            ImportFinishedInPart {
                ready: 1,
                chats: 3,
                projects_failed: 0,
                retry: false,
            }
            .content(),
        ),
        (
            "import-projects-in-part",
            ImportProjectsInPart {
                ready: 1,
                projects: 3,
                retry: false,
            }
            .content(),
        ),
        (
            "import-projects-missing",
            ImportProjectsMissing {
                chats: 1,
                projects_failed: 1,
                retry: true,
            }
            .content(),
        ),
        (
            "move-unconfirmed",
            MoveUnconfirmed {
                fonso: fonso(),
                to: None,
            }
            .content(),
        ),
        (
            "program-takes-no-messages",
            ProgramTakesNoMessages {
                module: module(),
                fonsos: Names::new(["Mara", "Sable"], 2),
                stuck: 600_000,
            }
            .content(),
        ),
        (
            "records-set-back",
            RecordsSetBack {
                from: SINCE,
                to: NEXT,
                now: NOW,
                without_chat: Some(names()),
            }
            .content(),
        ),
        (
            "spend-limit-too-little-left",
            SpendLimitTooLittleLeft(limit(LimitPeriod::Day, LimitCovers::Everything)).content(),
        ),
        (
            "spend-limit-used-up",
            SpendLimitUsedUp(SpendLimitFacts {
                used: Money::dollars(5_000_000_000),
                ..limit(LimitPeriod::Month, LimitCovers::Fonso(Some("Mara".into())))
            })
            .content(),
        ),
        (
            "work-stuck",
            WorkStuck {
                fonso: fonso(),
                kind: WorkKind::Worker,
                stuck: 60_000,
            }
            .content(),
        ),
        (
            "work-waits-for-any-room",
            WorkWaitsForAnyRoom(wait(1)).content(),
        ),
        (
            "work-waits-for-paid-choice",
            WorkWaitsForPaidChoice.content(),
        ),
        (
            "work-waits-for-room",
            WorkWaitsForRoom {
                model: Thing::new("example/model", "Example Model"),
                wait: wait(2),
            }
            .content(),
        ),
        (
            "change-stuck",
            ChangeStuck {
                fonso: fonso(),
                to: new_program(),
            }
            .content(),
        ),
        (
            "change-waits",
            ChangeWaits {
                fonso: fonso(),
                to: new_program(),
            }
            .content(),
        ),
        (
            "change-stalled",
            change_given_up(ChangeStop::Stalled(ChangeStep::Saving)),
        ),
        (
            "change-turn-paused",
            change_given_up(ChangeStop::TurnPaused(ChangePause::Spending)),
        ),
        (
            "change-turn-too-long",
            change_given_up(ChangeStop::TurnTooLong),
        ),
        (
            "change-part-failed",
            change_given_up(ChangeStop::PartFailed {
                module: module(),
                how: PartFailure::Silent,
            }),
        ),
        (
            "change-not-possible",
            change_given_up(ChangeStop::NotPossible(ChangeWhy::OlderMessagesDiffer)),
        ),
        (
            "message-not-delivered-offline",
            MessageNotDelivered {
                fonso: fonso(),
                to: Some(other_computer()),
                reason: MessageFailure::Offline {
                    waited: crate::fed_handoff::RETENTION_MS as u64,
                    preview: "Please look at the new plan.",
                },
            }
            .content(),
        ),
        (
            "message-not-delivered-file",
            MessageNotDelivered {
                fonso: fonso(),
                to: None,
                reason: MessageFailure::File,
            }
            .content(),
        ),
        (
            "message-not-delivered-long",
            MessageNotDelivered {
                fonso: fonso(),
                to: Some(other_computer()),
                reason: MessageFailure::TooLong,
            }
            .content(),
        ),
        (
            "message-delivered-late",
            MessageDeliveredLate {
                fonso: fonso(),
                to: None,
            }
            .content(),
        ),
        (
            "project-folder-gone",
            ProjectFolderGone {
                folder: "/workspace/example".into(),
            }
            .content(),
        ),
        (
            "worker-folder-not-joined",
            WorkerFolderNotJoined {
                folder: "/workspace/checkouts/example".into(),
            }
            .content(),
        ),
    ]
}
