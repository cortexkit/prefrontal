use super::*;
use fluent_bundle::{FluentArgs, FluentBundle, FluentResource, FluentValue};
use p::Value;
use prefrontal_core::causes::{list, CauseList};
use samples::*;

fn bundle() -> FluentBundle<FluentResource> {
    let ftl = include_str!("../../../../prefrontal-core/src/causes/phrases/en.ftl");
    // The names of CortexKit's parts come from the reader's own list. A list of names chooses
    // by how many it has, which this reader is told beside the names.
    let ftl = format!(
        "{}\n-agent-coordination = Agent Coordination\n-context-and-memory-manager = Context and Memory Manager\n-cortexkit = CortexKit\n",
        ftl.replace("{ $fonsos ->", "{ $fonsos-form ->")
    );
    let resource = FluentResource::try_new(ftl).expect("the English resource parses");
    let mut bundle = FluentBundle::new(vec!["en-US".parse().unwrap()]);
    bundle.set_use_isolating(false);
    bundle.add_resource(resource).unwrap();
    bundle
}

fn english(
    bundle: &FluentBundle<FluentResource>,
    list: &CauseList,
    words: &Text,
    written: &str,
) -> String {
    match words {
        Text::AsWritten => written.into(),
        Text::Written(text) => text.clone(),
        Text::Joined { join, of } => of
            .iter()
            .map(|text| english(bundle, list, text, written))
            .collect::<Vec<_>>()
            .join(match join.as_str() {
                "paragraphs" => "\n\n",
                "sentences" => " ",
                other => panic!("unknown join {other}"),
            }),
        Text::Phrase(phrase) => {
            let definition = list
                .phrases
                .iter()
                .find(|def| def.code == phrase.code)
                .unwrap();
            let mut args = FluentArgs::new();
            args.set("computer", "here");
            for spec in &definition.values {
                let name = spec.name.as_str();
                let value = match phrase.values.get(name) {
                    None if spec.optional => {
                        args.set(format!("{name}-form"), "missing");
                        "missing".into()
                    }
                    Some(Value::String(value)) => value.as_str().into(),
                    Some(Value::Thing {
                        name: Some(name), ..
                    }) => name.as_str().into(),
                    Some(Value::Names { names, total }) => {
                        let fonsos = Names::new(names, *total as usize);
                        args.set(
                            format!("{name}-form"),
                            if *total == 1 { "one" } else { "other" },
                        );
                        forms::names(&fonsos).into()
                    }
                    Some(Value::Money { nanos, .. }) => forms::money(Money {
                        nanos: *nanos,
                        currency: "USD",
                    })
                    .into(),
                    Some(Value::Integer(number)) => match spec.value_type.as_str() {
                        // Select on the number, but write it as our text does.
                        "count" if *number < 1_000 => FluentValue::from(*number),
                        "count" => forms::count(*number).into(),
                        "time" => moment(*number, NOW).into(),
                        "duration" => forms::span(*number).into(),
                        kind => panic!("unexpected integer type {kind}"),
                    },
                    other => panic!("unexpected value in {}: {other:?}", phrase.code),
                };
                args.set(if name == "provider" { "company" } else { name }, value);
            }
            let message = bundle.get_message(&phrase.code).unwrap();
            let mut errors = Vec::new();
            let english = bundle.format_pattern(message.value().unwrap(), Some(&args), &mut errors);
            assert!(errors.is_empty(), "{}: {errors:?}", phrase.code);
            english.into_owned()
        }
        _ => panic!("unexpected text {words:?}"),
    }
}

#[test]
fn the_reviewed_english_renders_every_notice_variant_word_for_word() {
    let bundle = bundle();
    let list = list();
    for notice in cases() {
        let json: serde_json::Value =
            serde_json::from_str(notice.words_json.as_deref().unwrap()).unwrap();
        assert_eq!(json.get("body").is_some(), notice.body.is_some());
        for (field, rendered) in [
            ("title", Some(notice.title.as_str())),
            ("body", notice.body.as_deref()),
        ] {
            if let Some(rendered) = rendered {
                let text: Text = serde_json::from_value(json[field].clone()).unwrap();
                list.allows_text(&text).unwrap();
                assert_eq!(
                    english(&bundle, &list, &text, rendered),
                    rendered,
                    "{field}: {text:?}"
                );
            }
        }
    }
}

fn cases() -> Vec<UserNoticeContent> {
    let mut cases = notice_cases()
        .into_iter()
        .map(|(_, notice)| notice)
        .collect::<Vec<_>>();
    cases.extend(
        [ChangeStep::Summary, ChangeStep::Check, ChangeStep::Saving]
            .map(|step| change_given_up(ChangeStop::Stalled(step))),
    );
    cases.extend(
        [
            ChangePause::Limit,
            ChangePause::Spending,
            ChangePause::SignIn,
            ChangePause::Other,
        ]
        .map(|why| change_given_up(ChangeStop::TurnPaused(why))),
    );
    cases.extend(
        [
            PartFailure::Refused,
            PartFailure::Silent,
            PartFailure::NotUnderstood,
        ]
        .map(|how| {
            change_given_up(ChangeStop::PartFailed {
                module: module(),
                how,
            })
        }),
    );
    cases.extend(
        [
            ChangeWhy::UnknownChat,
            ChangeWhy::MemoryMoving,
            ChangeWhy::MemoryMoved,
            ChangeWhy::Busy,
            ChangeWhy::NeedsAnAnswer,
            ChangeWhy::MemoryBehind,
            ChangeWhy::SummariesOff,
            ChangeWhy::OtherChangeOpen,
            ChangeWhy::NoCut,
            ChangeWhy::NoHistory,
            ChangeWhy::MemoryNotReady,
            ChangeWhy::MemoryRefused,
            ChangeWhy::OlderMessagesDiffer,
            ChangeWhy::OlderMessagesNotSaved,
            ChangeWhy::OlderMessagesNotRead,
            ChangeWhy::MemoryLeftBehind,
            ChangeWhy::Other,
        ]
        .map(|why| change_given_up(ChangeStop::NotPossible(why))),
    );
    for to in [None, Some(other_computer())] {
        for reason in [
            MessageFailure::Offline {
                waited: crate::fed_handoff::RETENTION_MS as u64,
                preview: "Please look at the new plan.",
            },
            MessageFailure::File,
            MessageFailure::TooLong,
        ] {
            cases.push(
                MessageNotDelivered {
                    fonso: fonso(),
                    to: to.clone(),
                    reason,
                }
                .content(),
            );
        }
        cases.push(MessageDeliveredLate { fonso: fonso(), to }.content());
    }
    let allow = ModuleGoneHow::Stopped;
    let remove = ModuleGoneHow::Removed;
    cases.extend([
        ChatModuleGone {
            module: module(),
            how: remove,
        }
        .content(),
        ChatModuleGoneNeeded {
            module: module(),
            how: allow,
            fonsos: None,
        }
        .content(),
        ChatModuleGoneNeeded {
            module: module(),
            how: allow,
            fonsos: Some(Names::new(["Ada"], 1)),
        }
        .content(),
        FonsoChatNotStarted {
            fonso: fonso(),
            outside: None,
        }
        .content(),
        MoveUnconfirmed {
            fonso: fonso(),
            to: Some(Thing::new("computer-b", "Laptop")),
        }
        .content(),
        RecordsSetBack {
            from: SINCE,
            to: NEXT,
            now: NOW,
            without_chat: None,
        }
        .content(),
    ]);
    for (count, reason) in [
        (
            0,
            TurnFailure::Interrupted {
                code: "fixture",
                diagnostic: "This is ours.",
            },
        ),
        (
            1,
            TurnFailure::ContextCeiling {
                window: None,
                diagnostic: "This is ours.",
            },
        ),
        (
            4,
            TurnFailure::ContextCeiling {
                window: Some(TokenWindow {
                    requested: 120_000,
                    window: 100_000,
                }),
                diagnostic: "This is ours.",
            },
        ),
    ] {
        cases.push(
            FonsoTurnsFail {
                fonso: fonso(),
                count,
                since: SINCE,
                now: NOW,
                reason,
            }
            .content(),
        );
    }
    for count in [0, 1, 4] {
        let model = Thing::new("example/model", "Example Model");
        let refusal = Some("A provider refusal — ".repeat(30));
        cases.extend([
            FonsoFolderNotApproved {
                fonso: fonso(),
                waiting: count,
            }
            .content(),
            FonsoChatRefusesMessages {
                fonso: fonso(),
                waiting: count,
                outside: refusal.as_deref(),
            }
            .content(),
            FonsoChatRefusesMessages {
                fonso: fonso(),
                waiting: count,
                outside: None,
            }
            .content(),
            FonsoGetsNoMessages {
                fonso: fonso(),
                waiting: count,
                outside: None,
            }
            .content(),
            FonsoMessagesOnHold {
                fonso: fonso(),
                waiting: count,
                outside: None,
            }
            .content(),
            WorkWaitsForRoom {
                model,
                wait: wait(count),
            }
            .content(),
            WorkWaitsForAnyRoom(wait(count)).content(),
            ImportFinished { chats: count }.content(),
        ]);
        for retry in [false, true] {
            cases.extend([
                ImportBroughtNothing {
                    chats: count,
                    projects_failed: 0,
                    retry,
                }
                .content(),
                ImportBroughtNothing {
                    chats: count,
                    projects_failed: 2,
                    retry,
                }
                .content(),
                ImportFinishedInPart {
                    ready: 1,
                    chats: 3,
                    projects_failed: count,
                    retry,
                }
                .content(),
                ImportProjectsMissing {
                    chats: count,
                    projects_failed: 2,
                    retry,
                }
                .content(),
                ImportProjectsInPart {
                    ready: 2,
                    projects: 3,
                    retry,
                }
                .content(),
            ]);
        }
    }
    for (kind, stuck) in [
        (WorkKind::Worker, 0),
        (WorkKind::Research, 45 * 60_000),
        (WorkKind::Review, 119 * 60_000),
        (WorkKind::Other, 150 * 60_000),
    ] {
        cases.push(
            WorkStuck {
                fonso: fonso(),
                kind,
                stuck,
            }
            .content(),
        );
    }
    for minutes in [1, 5, 60, 90, 180] {
        cases.push(
            FonsoWaitsForAnswer {
                fonso: fonso(),
                waited: minutes * 60_000,
                question: "Ask once.".into(),
            }
            .content(),
        );
    }
    let scopes = || {
        [
            LimitCovers::Everything,
            LimitCovers::Fonso(None),
            LimitCovers::Fonso(Some("Mara".into())),
            LimitCovers::Project(None),
            LimitCovers::Project(Some("Studio".into())),
            LimitCovers::SignIn(None),
            LimitCovers::SignIn(Some("Work".into())),
            LimitCovers::Other,
        ]
    };
    for period in [LimitPeriod::Day, LimitPeriod::Month, LimitPeriod::Other] {
        for (used_scope, left_scope) in scopes().into_iter().zip(scopes()) {
            cases.push(SpendLimitUsedUp(limit(period, used_scope)).content());
            cases.push(SpendLimitTooLittleLeft(limit(period, left_scope)).content());
        }
    }
    cases
}
