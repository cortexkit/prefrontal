use crate::attestation::VerifiedUserMessage;
use crate::manager_runtime::ManagerRuntime;
use crate::say::diff;
use crate::say::error::SayError;
use crate::say::input;
use crate::say::media;
use crate::say::push;
use crate::say::sent;
use crate::say::{QuoteWarning, ReplyIdentity, ReplyMessage};
use prefrontal_core::attestation::VerifiedWords;
use serde_json::json;

fn quote(
    message: Option<(i64, Result<VerifiedUserMessage, QuoteWarning>)>,
    session: &str,
    quoted: Option<&str>,
) -> (Option<ReplyIdentity>, Option<String>, Option<QuoteWarning>) {
    crate::say::quote(
        message.map(|(tag, message)| {
            (
                tag,
                message.map(|message| ReplyMessage::person(message).unwrap()),
            )
        }),
        session,
        quoted,
    )
}

fn verified(text: &str) -> VerifiedUserMessage {
    VerifiedUserMessage {
        mid: "runner-mid".into(),
        words: VerifiedWords::UserMessage {
            message_id: "app-id".into(),
            part_index: 0,
            text: text.into(),
        },
    }
}

#[test]
fn verified_quote_records_the_runner_mid_app_id_and_session() {
    let (identity, quoted, warning) = quote(
        Some((2, Ok(verified("Question one? Question two?")))),
        "native-session",
        Some("Question two?"),
    );
    let identity = identity.unwrap();
    assert_eq!(
        (
            identity.mid.as_str(),
            identity.source_id.as_str(),
            identity.session.as_str()
        ),
        ("runner-mid", "app-id", "native-session")
    );
    assert_eq!(quoted.as_deref(), Some("Question two?"));
    assert_eq!(warning, None);
}

#[test]
fn invalid_quote_does_not_replace_verified_reply_identity() {
    let (identity, quoted, warning) = quote(
        Some((2, Ok(verified("Typed exactly")))),
        "session",
        Some("typed exactly"),
    );
    assert_eq!(identity.unwrap().mid, "runner-mid");
    assert_eq!(quoted, None);
    assert_eq!(warning, Some(QuoteWarning::QuoteMismatch { tag: 2 }));
    let (identity, quoted, warning) = quote(
        Some((3, Err(QuoteWarning::ReplyNotPerson { tag: 3 }))),
        "session",
        Some("persona-authored"),
    );
    assert!(identity.is_none());
    assert_eq!(quoted, None);
    assert_eq!(warning, Some(QuoteWarning::ReplyNotPerson { tag: 3 }));
    assert_eq!(
        sent(warning, false)["structuredContent"],
        json!({"warning":"reply_not_person","tag":3})
    );
    assert_eq!(
        quote(None, "session", Some("no tag")).2,
        Some(QuoteWarning::QuoteNeedsReply)
    );
}

#[test]
fn quote_limit_and_push_excerpt_count_unicode_characters() {
    let text = "界".repeat(300);
    let (_, quoted, warning) = quote(Some((2, Ok(verified(&text)))), "session", Some(&text));
    assert_eq!(quoted, Some("界".repeat(280)));
    assert_eq!(warning, None);
    assert_eq!(
        push::excerpt(
            "**Build** <badge>ready</badge> <link-card title='Logs'/> [Open](https://example.org)"
        ),
        "Build ready Logs Open"
    );
    assert_eq!(push::excerpt(&text), "界".repeat(200));
}

#[tokio::test]
async fn bad_media_does_not_publish_a_preceding_local_file() {
    let (dir, store) = crate::runtime_tests::others::push_auth::test_store("say-media");
    let caller = crate::artifacts_v2::ArtifactCaller {
        agent_id: "media-head".into(),
        project_id: None,
    };
    let path = dir.join("hello.txt");
    std::fs::write(&path, "hello").unwrap();
    let image_path = dir.join("picture.png");
    image::DynamicImage::new_rgb8(3, 4)
        .save(&image_path)
        .unwrap();
    let runtime = ManagerRuntime::new_for_tests(
        store.clone(),
        dir.join("subc.json"),
        dir.join("store.sqlite"),
        dir.join("project"),
    );
    let item = || input::Media::Path {
        path: path.to_string_lossy().into_owned(),
        name: None,
    };
    let before = store
        .list_artifacts_for_agent("media-head", None)
        .unwrap()
        .len();
    let failed = media::prepare_all(
        &store,
        &caller,
        &runtime.shared_projects_consumer(),
        Some(dir.path()),
        vec![
            item(),
            input::Media::Artifact {
                artifact_id: "art_missing".into(),
            },
        ],
    )
    .await;
    assert_eq!(
        failed.err(),
        Some(SayError::UnknownArtifact {
            id: "art_missing".into()
        })
    );
    assert_eq!(
        store
            .list_artifacts_for_agent("media-head", None)
            .unwrap()
            .len(),
        before
    );

    let input = vec![
        item(),
        input::Media::Link {
            url: "https://example.invalid/never-fetched".into(),
            title: Some("link".into()),
            description: Some("details".into()),
        },
        input::Media::Path {
            path: image_path.to_string_lossy().into_owned(),
            name: None,
        },
    ];
    let prepared = media::prepare_all(
        &store,
        &caller,
        &runtime.shared_projects_consumer(),
        Some(dir.path()),
        input,
    )
    .await
    .unwrap();
    let resolved =
        serde_json::to_value(media::persist_all(&store, &caller, prepared).unwrap()).unwrap();
    let artifact_id = resolved[0]["artifact"].as_str().unwrap();
    assert_eq!(resolved[0]["kind"], "file");
    assert_eq!(resolved[0]["name"], "hello.txt");
    assert_eq!(resolved[0]["mime"], "text/plain");
    assert_eq!(resolved[0]["byteCount"], 5);
    assert_eq!(
        crate::artifacts_v2::read_core_file(&store, artifact_id).unwrap(),
        b"hello"
    );
    assert_eq!(
        resolved[1],
        json!({"kind":"link","url":"https://example.invalid/never-fetched","title":"link","description":"details"})
    );
    assert_eq!(resolved[2]["kind"], "image");
    assert_eq!(resolved[2]["mime"], "image/png");
    assert_eq!(resolved[2]["width"], 3);
    assert_eq!(resolved[2]["height"], 4);
    let prepared = media::prepare_all(
        &store,
        &caller,
        &runtime.shared_projects_consumer(),
        None,
        vec![input::Media::Artifact {
            artifact_id: artifact_id.into(),
        }],
    )
    .await
    .unwrap();
    let resolved_again =
        serde_json::to_value(media::persist_all(&store, &caller, prepared).unwrap()).unwrap();
    assert_eq!(resolved_again[0], resolved[0]);
}

#[test]
fn unified_diff_contains_commits_and_file_totals() {
    let dir = prefrontal_core_store::ScratchDir::new("say-git");
    let root = dir.as_ref();
    let git = |args: &[&str]| {
        let result = prefrontal_process::Command::new("git")
            .current_dir(root)
            .args([
                "-c",
                "user.name=Say Fixture",
                "-c",
                "user.email=say@example.invalid",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q"]);
    git(&[
        "remote",
        "add",
        "origin",
        "git@example.invalid:team/product.git",
    ]);
    std::fs::write(root.join("f.txt"), "original\n").unwrap();
    git(&["add", "f.txt"]);
    git(&["commit", "-qm", "initial"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(root.join("f.txt"), "new\nsecond\n").unwrap();
    git(&["commit", "-qam", "update"]);
    let head = git(&["rev-parse", "HEAD"]);
    assert_eq!(
        diff::prepare(root, "product", Some("missing-ref"), None, u64::MAX).err(),
        Some(SayError::UnknownCommit {
            commit: "missing-ref".into()
        })
    );
    assert_eq!(
        diff::prepare(root, "product", None, Some("missing-ref..HEAD"), u64::MAX).err(),
        Some(SayError::UnknownRange {
            range: "missing-ref..HEAD".into()
        })
    );
    for (commit, range) in [(Some("HEAD"), None), (None, Some("HEAD~1..HEAD"))] {
        let diff = diff::prepare(root, "product", commit, range, u64::MAX).unwrap();
        let mut patch = String::new();
        std::io::Read::read_to_string(&mut diff.patch.reader().unwrap(), &mut patch).unwrap();
        assert!(patch.contains("-original\n+new\n+second\n"));
        let size = diff.patch.byte_count();
        assert!(diff::prepare(root, "product", commit, range, size).is_ok());
        assert_eq!(
            diff::prepare(root, "product", commit, range, size - 1).err(),
            Some(SayError::DiffTooLarge {
                repo: "product".into(),
                limit: size - 1
            })
        );
        assert_eq!(
            serde_json::to_value(diff.repo).unwrap(),
            json!({"host":"example.invalid","owner":"team","name":"product"})
        );
        assert_eq!(
            serde_json::to_value(diff.files).unwrap(),
            json!([{"path":"f.txt","added":2,"removed":1}])
        );
        assert_eq!(
            serde_json::to_value(diff.totals).unwrap(),
            json!({"added":2,"removed":1})
        );
        if commit.is_some() {
            assert_eq!(
                serde_json::to_value(diff.revision).unwrap(),
                json!({"commit":head})
            );
        } else {
            assert_eq!(
                serde_json::to_value(diff.revision).unwrap(),
                json!({"range":{"base":base,"head":head}})
            );
        }
    }
}

use prefrontal_base::test_support::{host_frame_lists, steer_frame_claude_code};

struct SteerTag(serde_json::Value, serde_json::Value, serde_json::Value, u32);

#[async_trait::async_trait]
impl crate::attestation::TagReadPort for SteerTag {
    fn description(&self) -> &serde_json::Value {
        &self.1
    }

    fn plan(&self) -> &serde_json::Value {
        &self.2
    }

    fn serializer_profile(&self) -> Option<&str> {
        crate::attestation::serializer_profile_for_harness("claude-code")
    }

    async fn read_tag(
        &self,
        request: crate::attestation::TagReadRequest,
    ) -> Result<crate::attestation::TagReadReply, subc_protocol::ErrorBody> {
        assert_eq!(request.tag, 2);
        assert_eq!(request.call_key, "msg_fixture/toolu_say");
        crate::attestation::decode_tag_read(json!({"entry":self.0, "part":self.3}))
            .map_err(|err| subc_protocol::ErrorBody::new("bad_read", err.to_string()))
    }
}

async fn quote_steer_frame(
    steer: &steer_frame_claude_code::SteerFrame,
    words: &str,
    framed: bool,
    matches: bool,
) {
    let port = SteerTag(
        if framed {
            steer.entry.clone()
        } else {
            steer.without_host_frame()
        },
        json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]}),
        json!({"senders":[{"module":"occipital", "person":true}]}),
        0,
    );
    let verified =
        crate::attestation::resolve_user_message(2, Some("msg_fixture/toolu_say"), Some(&port))
            .await
            .unwrap();
    let (identity, quoted, warning) = quote(Some((2, Ok(verified))), "native-session", Some(words));
    let identity = identity.unwrap();
    assert_eq!(identity.mid, steer.entry["mid"].as_str().unwrap());
    assert_eq!(identity.source_id, format!("client-steer-{}", steer.number));
    assert_eq!(
        quoted.as_deref(),
        matches.then_some(words),
        "steer-{}",
        steer.number
    );
    assert_eq!(
        warning,
        (!matches).then_some(crate::say::QuoteWarning::QuoteMismatch { tag: 2 })
    );
}

#[tokio::test]
async fn steer_frame_claude_code_say_accepts_a_quote_of_the_persons_words() {
    for steer in steer_frame_claude_code::steer_frames() {
        quote_steer_frame(&steer, &steer.words, true, true).await;
    }
}

#[tokio::test]
async fn steer_frame_claude_code_say_refuses_quotes_only_in_the_host_wrapper() {
    use steer_frame_claude_code::{HEAD, TAIL};

    for steer in steer_frame_claude_code::steer_frames() {
        quote_steer_frame(&steer, HEAD.trim_end(), true, steer.number == 4).await;
        quote_steer_frame(&steer, TAIL.trim_start(), true, steer.number == 5).await;
        quote_steer_frame(&steer, HEAD.trim_end(), false, true).await;
        quote_steer_frame(&steer, TAIL.trim_start(), false, true).await;
    }
}

#[tokio::test]
async fn host_frame_list_quote_links_the_selected_verified_words_part() {
    use crate::say::QuoteWarning;

    for mut case in host_frame_lists::host_frame_lists() {
        case.entry["sender"] = json!("occipital");
        case.entry["client_message_id"] = json!("from-apps");
        for part in 0..=2 {
            let port = SteerTag(
                case.entry.clone(),
                json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]}),
                json!({"senders":[{"module":"occipital", "person":true}]}),
                part,
            );
            let verified = crate::attestation::resolve_user_message(
                2,
                Some("msg_fixture/toolu_say"),
                Some(&port),
            )
            .await;
            let text = case
                .words
                .and_then(|words| words.iter().find(|(index, _)| *index == part))
                .map(|(_, text)| *text);
            if let Some(text) = text {
                let verified = verified.unwrap();
                let (identity, quoted, warning) =
                    quote(Some((2, Ok(verified))), "native-session", Some(text));
                let identity = identity.unwrap();
                assert_eq!(
                    identity.mid,
                    format!(
                        "{}#host_frame:4:{part}",
                        case.entry["mid"].as_str().unwrap()
                    )
                );
                assert_eq!(quoted.as_deref(), Some(text));
                assert!(warning.is_none());
                let verified = crate::attestation::resolve_user_message(
                    2,
                    Some("msg_fixture/toolu_say"),
                    Some(&port),
                )
                .await
                .unwrap();
                let (_, quoted, warning) = quote(
                    Some((2, Ok(verified))),
                    "native-session",
                    Some(steer_frame_claude_code::HEAD),
                );
                assert!(quoted.is_none());
                assert_eq!(warning, Some(QuoteWarning::QuoteMismatch { tag: 2 }));
            } else {
                assert!(verified.is_err(), "{} part {part}", case.name);
            }
        }
    }
}

#[tokio::test]
async fn recorded_host_frames_quote_accepts_only_the_selected_words() {
    use crate::say::QuoteWarning;
    use steer_frame_claude_code::{HEAD, TAIL};

    for case in host_frame_lists::recorded_host_frames() {
        let port = |part| {
            SteerTag(
                case.entry.clone(),
                json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]}),
                json!({"senders":[{"module":"occipital", "person":true}]}),
                part,
            )
        };
        let words = case.words.unwrap();
        if words.len() == 2 {
            assert!(
                crate::attestation::resolve_user_message(
                    2,
                    Some("msg_fixture/toolu_say"),
                    Some(&port(0)),
                )
                .await
                .is_err(),
                "{}: tool result part",
                case.name
            );
        }
        let mut refused = Vec::new();
        let mid = case.entry["mid"].as_str().unwrap();
        let ordinal = case.entry["ordinal"].as_u64().unwrap();
        for (part, words) in words {
            let port = port(*part);
            let part_id = format!("{mid}#host_frame:{ordinal}:{part}");
            let app_id = case.entry["client_message_id"].as_str().unwrap_or(&part_id);
            for (text, accepted) in [
                (*words, true),
                (HEAD, false),
                (TAIL, false),
                ("echo: hi", false),
            ] {
                let verified = crate::attestation::resolve_user_message(
                    2,
                    Some("msg_fixture/toolu_say"),
                    Some(&port),
                )
                .await;
                let verified = match verified {
                    Ok(verified) => verified,
                    Err(err) => {
                        refused.push((part, err.code));
                        break;
                    }
                };
                let (identity, quoted, warning) =
                    quote(Some((2, Ok(verified))), "native-session", Some(text));
                let identity = identity.unwrap();
                assert_eq!(identity.mid, part_id, "{}", case.name);
                assert_eq!(identity.source_id, app_id, "{}", case.name);
                assert_eq!(
                    quoted.as_deref(),
                    accepted.then_some(text),
                    "{} part {part}: {text:?}",
                    case.name
                );
                assert_eq!(
                    warning,
                    (!accepted).then_some(QuoteWarning::QuoteMismatch { tag: 2 })
                );
            }
        }
        assert!(
            refused.is_empty(),
            "{}: tag lookup refused frame parts {refused:?} before quote matching",
            case.name
        );
    }
}
