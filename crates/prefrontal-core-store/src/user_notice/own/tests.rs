use super::*;
use fluent_bundle::{FluentArgs, FluentBundle, FluentResource, FluentValue};
use p::Value;
use prefrontal_core::causes::{list, CauseList};
use samples::*;

// The reviewed source keeps each message on one line. Fluent needs each
// select variant and each select's closing brace to start on its own line.
fn fluent_layout(source: &str) -> String {
    fn line_break(out: &mut String, depth: usize) {
        while out.ends_with(' ') {
            out.pop();
        }
        out.push('\n');
        out.extend(std::iter::repeat_n(' ', depth * 4));
    }
    let mut out = String::new();
    for line in source.lines() {
        if line.starts_with('#') {
            out.push_str(line);
        } else {
            let mut placeables = Vec::new();
            let mut chars = line.chars().peekable();
            while let Some(c) = chars.next() {
                match (c, chars.peek()) {
                    ('{', _) => placeables.push(false),
                    ('-', Some('>')) if !placeables.is_empty() => {
                        *placeables.last_mut().unwrap() = true;
                    }
                    ('*', Some('[')) | ('[', _) if placeables.last() == Some(&true) => {
                        line_break(&mut out, placeables.len());
                        if c == '*' {
                            out.push(c);
                            out.push(chars.next().unwrap());
                            continue;
                        }
                    }
                    ('}', _) if placeables.pop() == Some(true) => {
                        line_break(&mut out, placeables.len() + 1);
                    }
                    _ => {}
                }
                out.push(c);
            }
        }
        out.push('\n');
    }
    out.push_str("\n-agent-coordination = Agent Coordination\n-context-and-memory-manager = Context and Memory Manager\n");
    out
}

fn bundle() -> FluentBundle<FluentResource> {
    let ftl = include_str!("../../../../prefrontal-core/src/causes/phrases/en.ftl");
    let resource =
        FluentResource::try_new(fluent_layout(ftl)).expect("the English resource parses");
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
                    None if spec.optional => "missing".into(),
                    Some(Value::String(value)) => value.as_str().into(),
                    Some(Value::Thing {
                        name: Some(name), ..
                    }) => name.as_str().into(),
                    Some(Value::Names { names, total }) => {
                        let fonsos = Names::new(names, *total as usize);
                        let (and_last, more_noun) = match phrase.code.as_str() {
                            "chat_module_gone_needed_more" => (true, " Fonsos"),
                            "fonsos_without_chat" => (true, ""),
                            _ => (false, ""),
                        };
                        names_english(&fonsos, and_last, more_noun).into()
                    }
                    Some(Value::Money { nanos, .. }) => dollars(*nanos).into(),
                    Some(Value::Integer(number)) => match spec.value_type.as_str() {
                        "count" => FluentValue::from(*number),
                        "time" => match phrase.code.as_str() {
                            "fonso_turns_fail_more" => fonsos::turn_time(*number),
                            "spend_limit_used_up_more" | "spend_limit_too_little_left_more" => {
                                spend_reset_time(*number)
                            }
                            _ => crate::local_time::local_time(*number as i64, NOW),
                        }
                        .into(),
                        "duration" => match phrase.code.as_str() {
                            "fonso_waits_for_answer" => fonsos::decision_duration(*number),
                            "work_stuck_more" => system::stall_duration(*number),
                            _ => format!("{} minutes", *number / 60_000),
                        }
                        .into(),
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
