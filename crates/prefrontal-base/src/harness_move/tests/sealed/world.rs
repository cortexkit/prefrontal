//! Owners that keep state, as the real ones do. Each remembers its answers by
//! request key, insists that a repeat carries the same content, and refuses what
//! a real owner refuses. A test can stop the driver at any call, before the
//! owner acted or after it, so that its reply is lost.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
};

use async_trait::async_trait;
use prefrontal_core_store::{
    dev_descriptor,
    inbox::InboxTarget,
    open_migrated_for_tests,
    runner_head::{
        switch_harness::{app::AppSwitchStall, PlanPin, SwitchHistory},
        RunnerHeadBinding,
    },
    user_notice::UserNoticeContent,
    AlfonsoCoreStore,
};
use prefrontal_test_support::ScratchDir;
use rusqlite::OptionalExtension;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::checks::part;
use crate::{
    harness_move::{ports::*, start::runner_module, tests::held_sends::Sends, DriverRegistry},
    inbox::runner_head::RunnerHeadAdapter,
    llm_runner_consumer::catalog_policy::CatalogPolicy,
};

pub const HEAD: &str = "sealed-head";
pub const FIRST: &str = "ses_first";
/// Messages the model still sees after a summary; the ones before them are closed.
const IN_USE: u64 = 3;

/// Both stores with these format names.
pub fn formats(names: &[&str]) -> Formats {
    ["broca", "thalamus-harness"]
        .map(|store| {
            (
                store.into(),
                names.iter().map(|&name| name.into()).collect(),
            )
        })
        .into()
}

pub fn refused(code: &str) -> Refused {
    Refused {
        code: code.into(),
        message: "refused".into(),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stop {
    BeforeTheOwnerActed,
    BeforeTheReplyArrived,
}

/// A chat as its runner has it: the parts, then messages `first` to `last`.
#[derive(Clone, Debug)]
pub struct ChatState {
    pub runner: String,
    pub parts: Vec<SealedPart>,
    pub first: u64,
    pub last: u64,
    pub frozen_by: Option<String>,
    pub staged: bool,
    pub left: bool,
    /// The first view the chat got from a switch.
    pub view: Option<Value>,
}

impl ChatState {
    /// Every message from 1 to the newest exists exactly once.
    pub fn assert_whole(&self, last: u64) {
        let mut next = 1;
        for part in &self.parts {
            assert_eq!(part.first, next, "{self:?}");
            next = part.through.ordinal + 1;
        }
        assert_eq!((self.first, self.last), (next, last), "{self:?}");
    }
}

type Polls = Box<dyn FnMut(u64) -> Option<SealedFreeze> + Send>;
type PollsAgain = Box<dyn FnMut(u64) -> Option<CallResult<Answer<SealedFreeze, Refused>>> + Send>;

pub struct State {
    pub calls: Vec<String>,
    /// Whether the inbox was held when each call was made.
    pub held: Vec<bool>,
    pub effects: Vec<String>,
    /// What the person and the Fonso were told, by key.
    pub notices: BTreeMap<String, String>,
    answers: BTreeMap<String, (Value, Option<Value>)>,
    pub chats: BTreeMap<String, ChatState>,
    /// The freeze answers before the source is frozen and idle.
    pub polls: Polls,
    pub account_pause: Option<SealedFreeze>,
    pub account_cancel_failure: bool,
    polled: u64,
    /// The answers to the freeze after the summary before the source acts on it.
    pub polls_again: PollsAgain,
    polled_again: u64,
    /// Messages the model still sees. The summary lowers it to `IN_USE`.
    pub in_use: u64,
    /// Nothing of the chat was ever summarized, and there is nothing to
    /// summarize yet: the model still sees every message.
    pub young: bool,
    /// The first view that the memory module gives a moved chat.
    pub view: Value,
    pub stop: Option<(usize, Stop)>,
    pub seals: bool,
    pub broca_reads: Option<Vec<String>>,
    pub translates: bool,
    /// What a runner's describe says it reads, or that it doesn't answer.
    pub readable: CallResult<Option<Formats>>,
    /// What the old chat's `session.head` says it needs.
    pub needed: CallResult<Option<Formats>>,
    pub head_reads: usize,
    /// What the frozen chat needs.
    pub frozen_formats: Option<Formats>,
    pub compaction: bool,
    /// What the last model request took.
    pub size: u64,
    pub size_known: bool,
    pub limit: Option<u64>,
    pub freeze_refusal: Option<&'static str>,
    pub edit_list: Option<fn(&mut Vec<SealedPart>)>,
    pub import_refusal: Option<&'static str>,
    pub lost_import: Option<CallFailure>,
    /// The answer to every import, whatever the import did.
    pub import_failure: Option<fn() -> CallFailure>,
    /// The new runner refuses to undo an import, for a reason of its own.
    pub keeps_import: bool,
    /// The old runner refuses to let its chat go on, for a reason of its own.
    pub keeps_frozen: bool,
    /// The old session has a compaction provider, so an import answers a list.
    pub lists: bool,
    pub checks: VecDeque<MoveCheck>,
    /// A plan composed now names a compaction provider.
    pub plans_compaction: bool,
    /// How often nobody can say yet whether it does.
    pub plan_unread: usize,
    /// The call after which `plans_compaction` turns true.
    pub compaction_comes_with: Option<&'static str>,
    /// How the source fails to drop a package.
    pub release_failure: Option<CallFailure>,
    /// How Agent Foundational Toolkit fails to copy the undo history, every time.
    pub undo_failure: Option<CallFailure>,
    /// How the start of the new chat fails before it succeeds.
    pub start_failures: VecDeque<CallFailure>,
    /// How many first sends find that a module changed its part of the plan.
    pub stale_plans: usize,
    /// Whether a switch may stop after the point of no return.
    pub may_get_stuck: bool,
}

impl State {
    pub fn request(&self, key: &str) -> &Value {
        &self.answers[key].0
    }

    /// Every request under one key must be the same.
    fn same_request(&mut self, key: &str, request: &impl Serialize) {
        let request = json!(request);
        let (first, _) = self
            .answers
            .entry(key.into())
            .or_insert_with(|| (request.clone(), None));
        assert_eq!(*first, request, "{key} was reused for another request");
    }

    /// Act once for a key, and answer every repeat with the first answer.
    fn once<T: Serialize + DeserializeOwned>(
        &mut self,
        key: &str,
        request: &impl Serialize,
        act: impl FnOnce(&mut Self) -> T,
    ) -> T {
        self.same_request(key, request);
        if let Some(answer) = self.answers[key].1.clone() {
            return serde_json::from_value(answer).unwrap();
        }
        let answer = act(self);
        self.effects.push(key.into());
        self.answers.get_mut(key).unwrap().1 = Some(json!(answer));
        answer
    }

    fn chat(&mut self, session: &str) -> &mut ChatState {
        let chat = self.chats.get_mut(session).expect("a known chat");
        assert!(!chat.left, "{session} was left for good");
        chat
    }

    fn plan(&self) -> Value {
        let mut plan = json!({"items": []});
        if self.plans_compaction {
            plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        }
        plan
    }

    fn start(&mut self, binding: &RunnerHeadBinding) {
        assert!(
            self.lists || binding.plan["compaction_item"].is_null(),
            "a compaction provider starts without the chat's memory"
        );
        self.chat(&binding.native_session).staged = false;
    }

    /// Seal every closed message. A runner lets its own last part grow and
    /// starts a new one after a part of another runner.
    fn seal(&mut self, session: &str) -> SealedHistory {
        let (size, limit, edit) = (
            self.size_known.then_some(self.size),
            self.limit,
            self.edit_list,
        );
        let (in_use, young) = (self.in_use, self.young);
        let chat = self.chat(session);
        let border = if young { 0 } else { chat.last - in_use };
        if border >= chat.first {
            let grows = chat
                .parts
                .last()
                .filter(|part| part.store == chat.runner)
                .map(|part| part.first);
            if grows.is_some() {
                chat.parts.pop();
            }
            let first = grows.unwrap_or(chat.first);
            chat.parts.push(part(&chat.runner, first, border));
            chat.first = border + 1;
        }
        let mut parts = chat.parts.clone();
        if let Some(edit) = edit {
            edit(&mut parts);
        }
        SealedHistory {
            parts,
            fits: size.zip(limit).is_some_and(|(size, limit)| size <= limit),
            size,
            through: NewestMessage {
                mid: format!("m{}", chat.last),
                source_entry: chat.last,
            },
        }
    }
}

pub struct World {
    store: Arc<AlfonsoCoreStore>,
    state: Mutex<State>,
    stopped: Arc<Notify>,
}

impl World {
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    async fn call<T>(&self, name: &str, act: impl FnOnce(&mut State) -> T) -> T {
        let held = self
            .store
            .inbox_move_hold_active(&InboxTarget::Head(HEAD.into()))
            .unwrap();
        let stop = {
            let mut state = self.state();
            state.calls.push(name.into());
            state.held.push(held);
            let now = state.calls.len();
            state.stop.take_if(|(at, _)| *at == now)
        };
        if matches!(stop, Some((_, Stop::BeforeTheOwnerActed))) {
            self.stopped.notify_one();
            std::future::pending::<()>().await;
        }
        let answer = {
            let mut state = self.state();
            if state.compaction_comes_with == Some(name) {
                state.plans_compaction = true;
            }
            act(&mut state)
        };
        if stop.is_some() {
            self.stopped.notify_one();
            std::future::pending::<()>().await;
        }
        answer
    }
}

#[async_trait]
impl SealedRunner for World {
    async fn end_account_wait(&self, id: &str, source: &RunnerHeadBinding) -> CallResult<bool> {
        self.call("end_account_wait", |state| {
            if state.account_cancel_failure {
                return Err(CallFailure::transport(
                    "offline",
                    "the runner did not answer",
                    false,
                ));
            }
            if state.account_pause.take().is_none() {
                return Ok(false);
            }
            let record = self
                .store
                .reserve_runner_head_move_wait(source, "paused-run", Some(id), 100)
                .unwrap()
                .unwrap();
            assert!(self
                .store
                .mark_runner_head_move_wait_dispatching(HEAD, &record)
                .unwrap());
            self.store
                .finish_runner_head_move_wait(HEAD, &record, true, 100)
                .unwrap();
            assert!(matches!(
                claim_move_wait_at(&self.store, 120_100),
                prefrontal_core_store::inbox::ClaimReply::NothingClaimable
            ));
            let mut observed = self.store.runner_head_observation(HEAD).unwrap();
            observed.observe_pause(None, 100);
            observed.busy = Some(false);
            self.store
                .record_runner_head_observation(source, &observed)
                .unwrap();
            Ok(true)
        })
        .await
    }

    async fn sealed_stores(&self, runner: &str, _: &str) -> CallResult<Option<SealedStores>> {
        let state = self.state();
        let formats = state.readable.clone()?;
        let reads = if runner == "broca" {
            state.broca_reads.clone()
        } else {
            Some(vec!["thalamus-harness".into(), "broca".into()])
        };
        Ok(reads.filter(|_| state.seals).map(|reads| SealedStores {
            store: runner.into(),
            reads,
            formats,
        }))
    }

    async fn needed_formats(&self, source: &RunnerHeadBinding) -> CallResult<Option<Formats>> {
        // Other reads may ask while this one is under way.
        tokio::task::yield_now().await;
        let mut state = self.state();
        assert!(state.chats.contains_key(&source.native_session));
        state.head_reads += 1;
        state.needed.clone()
    }

    async fn freeze_sealed(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedFreezeRequest,
    ) -> CallResult<Answer<SealedFreeze, Refused>> {
        let first = format!("{}:freeze", request.move_id);
        let again = request.request_key != first;
        let name = if again { "freeze_again" } else { "freeze" };
        self.call(name, |state| {
            state.same_request(&request.request_key, request);
            if again {
                // Only the key may differ, and the chat stays frozen in between.
                let mut repeated = json!(request);
                repeated["request_key"] = json!(first);
                assert_eq!(state.answers[&first].0, repeated);
                let chat = state.chat(&source.native_session);
                assert_eq!(chat.frozen_by.as_ref(), Some(&request.move_id));
                let polled = state.polled_again;
                state.polled_again += 1;
                if let Some(answer) = (state.polls_again)(polled) {
                    return answer;
                }
            }
            if let Some(code) = state.freeze_refusal {
                state.chat(&source.native_session).frozen_by = Some(request.move_id.clone());
                return Ok(Answer::Refused(refused(code)));
            }
            let answered = state.answers[&request.request_key].1.is_some();
            if !answered && !again {
                if let Some(answer) = state.account_pause.clone() {
                    state.chat(&source.native_session).frozen_by = Some(request.move_id.clone());
                    return Ok(Answer::Accepted(answer));
                }
                let polled = state.polled;
                state.polled += 1;
                if let Some(answer) = (state.polls)(polled) {
                    if !matches!(answer, SealedFreeze::Sealing { .. }) {
                        state.chat(&source.native_session).frozen_by =
                            Some(request.move_id.clone());
                    }
                    return Ok(Answer::Accepted(answer));
                }
            }
            let sealed = state.once(&request.request_key, request, |state| {
                state.chat(&source.native_session).frozen_by = Some(request.move_id.clone());
                (state.size > 0).then(|| state.seal(&source.native_session))
            });
            Ok(Answer::Accepted(SealedFreeze::Frozen {
                history: sealed,
                formats: state.frozen_formats.clone(),
            }))
        })
        .await
    }

    async fn export_sealed(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedExportRequest,
    ) -> CallResult<Answer<MovePackage, Refused>> {
        Ok(self
            .call("export", |state| {
                let package = state.once(&request.request_key, request, |state| {
                    let chat = state.chat(&source.native_session);
                    assert_eq!(chat.frozen_by.as_ref(), Some(&request.move_id));
                    assert_eq!(request.through_mid, format!("m{}", chat.last));
                    MovePackage {
                        runner_module: chat.runner.clone(),
                        package_id: format!("{}-{}", chat.first, chat.last),
                        bytes: 10,
                        sha256: "package".into(),
                    }
                });
                Answer::Accepted(package)
            })
            .await)
    }

    async fn import_sealed(
        &self,
        request: &SealedImportRequest,
    ) -> CallResult<Answer<SealedImport, Refused>> {
        let answer = self
            .call("import", |state| {
                if let Some(code) = state.import_refusal {
                    return Answer::Refused(Refused {
                        code: code.into(),
                        message: "refused".into(),
                    });
                }
                let import = state.once(&request.request_key, request, |state| {
                    let session = request.session_name.clone();
                    let (first, last) = request.package.package_id.split_once('-').unwrap();
                    let staged = ChatState {
                        runner: request.runner.clone(),
                        parts: request.parts.clone(),
                        first: first.parse().unwrap(),
                        last: last.parse().unwrap(),
                        frozen_by: None,
                        staged: true,
                        left: false,
                        view: None,
                    };
                    let earlier = state.chats.insert(session.clone(), staged);
                    assert!(earlier.is_none(), "{session} exists already");
                    SealedImport {
                        session_ref_new: format!("ref:{session}"),
                        // The harness may give the session an id of its own,
                        // which no route and no binding may ever use.
                        session_id_new: format!("own:{session}"),
                        list: state.lists.then(|| MoveList {
                            id: format!("list-{session}"),
                            messages: 3,
                            bytes: 30,
                            sha256: "list".into(),
                        }),
                    }
                });
                Answer::Accepted(import)
            })
            .await;
        if let Some(failure) = self.state().import_failure {
            return Err(failure());
        }
        self.state().lost_import.take().map_or(Ok(answer), Err)
    }

    async fn abort_sealed(
        &self,
        chat: &Chat,
        request: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>> {
        self.call("abort", |state| {
            // Model Runner 0.4.296 refuses the abort of a chat it never had.
            let repeated = state.answers.contains_key(&request.request_key);
            if !repeated && !state.chats.contains_key(&chat.session) {
                return Err(CallFailure::OwnerRefused {
                    code: "harness_move_not_permitted".into(),
                    message: "only the session's owner may do this".into(),
                });
            }
            let staged = state.chats.get(&chat.session).is_some_and(|c| c.staged);
            if (staged && state.keeps_import) || (!staged && state.keeps_frozen) {
                return Err(CallFailure::OwnerRefused {
                    code: "a_later_code".into(),
                    message: "a later rule".into(),
                });
            }
            state.once(&request.request_key, &(chat, request), |state| {
                if state
                    .chats
                    .get(&chat.session)
                    .is_some_and(|chat| chat.staged)
                {
                    state.chats.remove(&chat.session);
                } else if let Some(chat) = state.chats.get_mut(&chat.session) {
                    assert!(!chat.left);
                    chat.frozen_by.take_if(|by| *by == request.move_id);
                }
            });
            Ok(Answer::Accepted(()))
        })
        .await
    }

    async fn install_sealed_view(
        &self,
        switch_id: &str,
        destination: &Chat,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        Ok(self
            .call("view", |state| {
                let key = format!("{switch_id}:view");
                state.once(&key, &(destination, request), |state| {
                    let chat = state.chat(&destination.session);
                    assert!(chat.staged);
                    chat.view = Some(request.view.clone());
                });
                Answer::Accepted(())
            })
            .await)
    }

    async fn release_package(
        &self,
        source: &RunnerHeadBinding,
        package_id: &str,
    ) -> CallResult<Answer<(), Refused>> {
        self.call("release_package", |state| {
            if let Some(failure) = state.release_failure.clone() {
                return Err(failure);
            }
            // The driver asks again when it lost the answer to `leave`, so the
            // session may have been left already.
            let chat = &state.chats[&source.native_session];
            assert_eq!(package_id, format!("{}-{}", chat.first, chat.last));
            state.once(&format!("release:{package_id}"), &package_id, |_| ());
            Ok(Answer::Accepted(()))
        })
        .await
    }

    async fn leave(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>> {
        Ok(self
            .call("leave", |state| {
                state.once(&request.request_key, request, |state| {
                    let running = state
                        .chats
                        .values()
                        .filter(|chat| !chat.staged && !chat.left)
                        .count();
                    assert_eq!(running, 2, "the new chat must run before the old one ends");
                    let chat = state.chat(&source.native_session);
                    assert_eq!(chat.frozen_by.as_ref(), Some(&request.move_id));
                    chat.left = true;
                });
                Answer::Accepted(())
            })
            .await)
    }
}

pub fn claim_move_wait_at(
    store: &AlfonsoCoreStore,
    now_ms: i64,
) -> prefrontal_core_store::inbox::ClaimReply {
    use prefrontal_core_store::inbox::{move_wait, ActivityObservation, ClaimTrigger, InboxClaim};
    let target = InboxTarget::Head(HEAD.into());
    let residence = store.inbox_target_residence(&target).unwrap().unwrap();
    let entries = store.inbox_listing(HEAD, now_ms).unwrap().entries;
    let item = &entries
        .iter()
        .find(|entry| entry.item.family == move_wait::FAMILY)
        .unwrap()
        .item;
    store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: residence.epoch,
            observation: ActivityObservation {
                boot_id: "fixture".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms,
        })
        .unwrap()
}

/// Calls needed by an old copy row.
#[async_trait]
impl Thalamus for World {
    async fn freeze(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<Freeze> {
        self.call("copy_freeze", |state| {
            let chat = state.chat(&source.native_session);
            assert_eq!(chat.frozen_by, None, "the sealed freeze must be lifted");
            chat.frozen_by = Some(format!("copy of {switch_id}"));
        })
        .await;
        Ok(Freeze::Frozen)
    }

    async fn translate(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
        request: &TranslateRequest,
    ) -> CallResult<Answer<Translation, TranslateRefusal>> {
        let session = request
            .session_name
            .clone()
            .unwrap_or_else(|| format!("ses_minted_{switch_id}"));
        let translated = self
            .call("translate", |state| {
                if !state.translates {
                    return false;
                }
                let mut copy = state.chat(&source.native_session).clone();
                assert!(copy.parts.is_empty(), "a copy would lose the sealed parts");
                copy.staged = true;
                copy.frozen_by = None;
                state.chats.insert(session.clone(), copy);
                true
            })
            .await;
        if !translated {
            return Ok(Answer::Refused(TranslateRefusal::InvalidParams));
        }
        Ok(Answer::Accepted(Translation::Thalamus {
            session_ref_new: format!("ref:{session}"),
            session_id_new: session,
            list: MoveList {
                id: "copy-list".into(),
                messages: 1,
                bytes: 1,
                sha256: "copy".into(),
            },
        }))
    }

    async fn abort(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<Answer<(), Refused>> {
        self.call("copy_abort", |state| {
            state.chats.retain(|_, chat| !chat.staged);
            state
                .chat(&source.native_session)
                .frozen_by
                .take_if(|by| *by == format!("copy of {switch_id}"));
        })
        .await;
        Ok(Answer::Accepted(()))
    }

    async fn install_view(
        &self,
        _: &str,
        _: &RunnerHeadBinding,
        _: &str,
        _: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        self.call("copy_view", |_| Ok(Answer::Accepted(()))).await
    }

    async fn release_source(
        &self,
        _: &str,
        _: &RunnerHeadBinding,
    ) -> CallResult<Answer<Release, Refused>> {
        panic!("a sealed switch leaves its source and never releases it")
    }
}

#[async_trait]
impl ModelRunner for World {
    async fn import(&self, _: &ImportRequest) -> CallResult<Answer<MoveList, ImportRefusal>> {
        panic!("a sealed switch doesn't import a copy")
    }

    async fn release(&self, _: &str, _: &Chat) -> CallResult<Answer<Release, Refused>> {
        panic!("a sealed switch aborts its destination and never releases it")
    }

    async fn install_view(
        &self,
        _: &str,
        _: &Chat,
        _: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        panic!("a sealed switch installs its view with the sealed call")
    }
}

#[async_trait]
impl MagicContext for World {
    async fn follows_sealed_history(&self) -> CallResult<bool> {
        Ok(self.state().compaction)
    }

    async fn wrapup_start(
        &self,
        switch_id: &str,
        chat: &Chat,
    ) -> CallResult<Answer<WrapUpStart, WrapUpRefusal>> {
        Ok(self
            .call("wrap_up", |state| {
                state.once(&format!("{switch_id}:wrap_up"), chat, |state| {
                    state.in_use = IN_USE;
                    let young = state.young;
                    let chat = state.chat(&chat.session);
                    assert!(chat.frozen_by.is_some());
                    Answer::Accepted(WrapUpStart::NothingToDo {
                        through_message_id: (!young).then(|| format!("m{}", chat.last)),
                    })
                })
            })
            .await)
    }

    async fn summarizer_watch(&self, _: &str, _: &Chat) -> CallResult<Box<dyn SummarizerWatch>> {
        panic!("the summary needs no wait here")
    }

    async fn summarizer_read(&self, _: &str, _: &Chat) -> CallResult<SummarizerRead> {
        panic!("the summary needs no wait here")
    }

    async fn move_check(&self, request: &MoveRequest) -> CallResult<MoveCheck> {
        Ok(self
            .call("check", |state| {
                let chat = state.chat(&request.destination.session);
                assert!(chat.staged && chat.view.is_none());
                state.once(&format!("{}:check", request.switch_id), request, |state| {
                    state.checks.pop_front().unwrap_or(MoveCheck::Ok)
                })
            })
            .await)
    }

    async fn move_run(&self, request: &MoveRequest) -> CallResult<MoveRun> {
        let view = self
            .call("move_run", |state| {
                let check = &state.answers[&format!("{}:check", request.switch_id)];
                assert_eq!(
                    check.0,
                    json!(request),
                    "move.run did not use the checked list"
                );
                assert!(matches!(
                    serde_json::from_value(check.1.clone().unwrap()).unwrap(),
                    MoveCheck::Ok | MoveCheck::OkWithPromptTokens { .. }
                ));
                state.once(&format!("{}:run", request.switch_id), request, |_| ());
                state.view.clone()
            })
            .await;
        Ok(MoveRun::Done {
            view,
            tag_checkpoint: json!({"floor": 1}),
            source_advanced: false,
        })
    }
}

#[async_trait]
impl Aft for World {
    async fn copy_session(&self, request: &CodeHistoryRequest) -> CallResult<CodeHistoryCopy> {
        self.call("code_history", |state| {
            if let Some(failure) = state.undo_failure.clone() {
                return Err(failure);
            }
            state.once(&request.request_key, request, |_| ());
            Ok(CodeHistoryCopy::Done {
                undo_files: 1,
                undo_entries: 1,
                checkpoints: 1,
                dropped: BTreeMap::new(),
                already_done: false,
            })
        })
        .await
    }
}

#[async_trait]
impl Start for World {
    async fn input_limit(&self, _: &str, _: &Value) -> Option<u64> {
        // Each read finds another limit, as after a catalog update. Only the
        // first one may ever be sent.
        self.call("input_limit", |state| {
            state.limit = state.limit.map(|limit| limit + 1);
            state.limit
        })
        .await
    }

    async fn plans_compaction(&self, staged: &RunnerHeadBinding) -> CallResult<bool> {
        self.call("plan_compaction", |state| {
            assert!(state.chat(&staged.native_session).staged);
            if state.plan_unread > 0 {
                state.plan_unread -= 1;
                return Err(CallFailure::transport("module_absent", "restarting", true));
            }
            Ok(state.plans_compaction)
        })
        .await
    }

    /// The runtime's commit path, which for a sealed switch stops before finish.
    async fn commit_thalamus(&self, switch_id: &str) -> CallResult<Commit> {
        let store = &self.store;
        self.call("commit", |state| {
            if let Some(failure) = state.start_failures.pop_front() {
                return Err(failure);
            }
            let now = crate::clock::now_ms();
            let row = store.runner_head_switch(switch_id).unwrap().unwrap();
            let mut binding = row.destination.unwrap();
            if binding.plan_identity.is_empty() {
                binding.plan_identity = format!("plan-{switch_id}");
                binding.plan = state.plan();
                match store
                    .pin_runner_head_switch_route_plan(switch_id, &binding, None)
                    .unwrap()
                {
                    PlanPin::Pinned => {}
                    PlanPin::MemoryLeftBehind => return Ok(Commit::MemoryLeftBehind),
                    PlanPin::SwitchChanged => panic!("the switch changed under its commit"),
                }
            }
            state.once(&format!("{switch_id}:start"), &(), |state| {
                state.start(&binding);
            });
            if binding.adopted_at_ms.is_none() {
                assert!(store.authorize_runner_head_switch_start(switch_id).unwrap());
                assert!(store
                    .record_runner_head_switch_host_start(switch_id, &json!({}), now)
                    .unwrap());
                assert!(store
                    .confirm_runner_head_switch_adopted(switch_id, now)
                    .unwrap());
            }
            if row.history == SwitchHistory::Copy {
                state.chats.retain(|_, chat| chat.frozen_by.is_none());
                assert!(store.finish_runner_head_switch(switch_id, now).unwrap());
            }
            Ok(Commit::Committed)
        })
        .await
    }

    async fn compose_broca(
        &self,
        switch_id: &str,
        _: &RunnerHeadBinding,
    ) -> CallResult<ComposedPlan> {
        Ok(ComposedPlan {
            plan: self.call("compose", |state| state.plan()).await,
            identity: format!("plan-{switch_id}"),
            route_projection: None,
        })
    }

    async fn first_send(
        &self,
        pinned: &RunnerHeadBinding,
        request: &FirstSend,
    ) -> CallResult<Answer<Value, Refused>> {
        self.call("first_send", |state| {
            if state.stale_plans > 0 {
                // A refused first send writes nothing, its id included.
                state.stale_plans -= 1;
                return Ok(Answer::Refused(Refused {
                    code: "plan_stale".into(),
                    message: "a module changed its tools".into(),
                }));
            }
            state.same_request(&request.send_id, &(pinned, request));
            if let Some(failure) = state.start_failures.pop_front() {
                return Err(failure);
            }
            state.once(&request.send_id, &(pinned, request), |state| {
                state.start(pinned);
            });
            // Model Runner's first message says what the notice says elsewhere.
            state
                .notices
                .insert(request.send_id.clone(), request.prompt.into());
            Ok(Answer::Accepted(json!({"state": "active"})))
        })
        .await
    }

    async fn register(&self, switch_id: &str, destination: &RunnerHeadBinding) -> CallResult<()> {
        self.call("register", |state| {
            state.once(
                &format!("{switch_id}:register"),
                &Chat::from(destination),
                |_| (),
            );
        })
        .await;
        Ok(())
    }

    async fn end_binding(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<()> {
        self.call("end_binding", |state| {
            state.once(
                &format!("{switch_id}:end_binding"),
                &Chat::from(source),
                |_| (),
            );
        })
        .await;
        Ok(())
    }
}

#[async_trait]
impl Notices for World {
    async fn person_stuck(
        &self,
        id: &str,
        episode: i64,
        content: UserNoticeContent,
    ) -> CallResult<()> {
        assert!(
            self.state().may_get_stuck,
            "{id} got stuck, episode {episode}"
        );
        self.person_notice(&format!("{id}:stuck:{episode}"), &content)
            .await
    }

    async fn person_waiting(&self, id: &str, content: UserNoticeContent) -> CallResult<()> {
        let text = Self::notice_text(&content);
        self.store
            .send_app_runner_head_switch_waiting_notice(id, content, crate::clock::now_ms)
            .unwrap();
        self.notice(&format!("{id}:waiting"), &text).await
    }

    async fn alfonso_done(&self, _: &str, key: &str, text: &str) -> CallResult<()> {
        self.notice(key, text).await
    }

    async fn person_stalled(
        &self,
        id: &str,
        stall: AppSwitchStall,
        content: UserNoticeContent,
    ) -> CallResult<()> {
        self.person_notice(&format!("{id}:{}:person", stall.as_str()), &content)
            .await
    }

    async fn alfonso_stalled(
        &self,
        _: &str,
        _: AppSwitchStall,
        key: &str,
        text: &str,
    ) -> CallResult<()> {
        self.notice(key, text).await
    }
}

impl World {
    fn notice_text(content: &UserNoticeContent) -> String {
        format!("{} {}", content.title, content.body.as_deref().unwrap())
    }

    async fn person_notice(&self, key: &str, content: &UserNoticeContent) -> CallResult<()> {
        self.notice(key, &Self::notice_text(content)).await
    }

    async fn notice(&self, key: &str, text: &str) -> CallResult<()> {
        self.call("notice", |state| {
            state.once(key, &text, |_| ());
            state.notices.insert(key.into(), text.into());
        })
        .await;
        Ok(())
    }
}

pub struct Rig {
    _scratch: ScratchDir,
    pub store: Arc<AlfonsoCoreStore>,
    pub world: Arc<World>,
    pub registry: DriverRegistry,
    pub sends: Arc<Sends>,
    pub adapter: RunnerHeadAdapter,
    pub catalog: Option<Arc<CatalogPolicy>>,
}

impl Rig {
    /// A chat of ten messages on OpenCode 2 that nothing has moved yet. The
    /// source seals in two steps and then still runs one accepted message.
    pub fn new() -> Self {
        Self::on("opencode2")
    }

    pub fn on(harness: &str) -> Self {
        Self::with_catalog(harness, None)
    }

    pub fn with_catalog(harness: &str, catalog: Option<Arc<CatalogPolicy>>) -> Self {
        let scratch = ScratchDir::new("sealed-switch");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "sealed-switch",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        store
            .register_inbox_test_head(HEAD, harness, FIRST)
            .unwrap();
        let source = RunnerHeadBinding {
            agent_id: HEAD.into(),
            runner_module: "thalamus-harness".into(),
            harness: harness.into(),
            native_session: FIRST.into(),
            project_root: "/project".into(),
            model: model(),
            plan: json!({"items": []}),
            plan_identity: "source-plan".into(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(1),
        };
        store.record_runner_head_plan(&source, 1).unwrap();
        assert!(store
            .mark_runner_head_host_started(HEAD, "source-plan", 1)
            .unwrap());
        assert!(store
            .mark_runner_head_adopted(HEAD, "source-plan", 1)
            .unwrap());
        let world = Arc::new(World {
            store: store.clone(),
            state: Mutex::new(State {
                calls: vec![],
                held: vec![],
                effects: vec![],
                notices: BTreeMap::new(),
                answers: BTreeMap::new(),
                chats: BTreeMap::from([(
                    FIRST.into(),
                    ChatState {
                        runner: "thalamus-harness".into(),
                        parts: vec![],
                        first: 1,
                        last: 10,
                        frozen_by: None,
                        staged: false,
                        left: false,
                        view: None,
                    },
                )]),
                polls: Box::new(|poll| match poll {
                    0 | 1 => Some(SealedFreeze::Sealing {
                        done: poll * 3,
                        total: 7,
                    }),
                    2 => Some(SealedFreeze::Busy(None)),
                    _ => None,
                }),
                polled: 0,
                account_pause: None,
                account_cancel_failure: false,
                polls_again: Box::new(|_| None),
                polled_again: 0,
                in_use: IN_USE,
                young: false,
                view: json!({"moved": true}),
                stop: None,
                seals: true,
                broca_reads: Some(vec!["thalamus-harness".into(), "broca".into()]),
                translates: true,
                readable: Ok(Some(formats(&["record/v1", "record/v2"]))),
                needed: Ok(Some(formats(&["record/v1"]))),
                head_reads: 0,
                frozen_formats: Some(formats(&["record/v1"])),
                compaction: true,
                size: 100,
                size_known: true,
                limit: Some(1_000),
                freeze_refusal: None,
                edit_list: None,
                import_refusal: None,
                lost_import: None,
                import_failure: None,
                keeps_import: false,
                keeps_frozen: false,
                lists: true,
                checks: VecDeque::new(),
                plans_compaction: true,
                plan_unread: 0,
                compaction_comes_with: None,
                may_get_stuck: false,
                release_failure: None,
                undo_failure: None,
                start_failures: VecDeque::new(),
                stale_plans: 0,
            }),
            stopped: Arc::default(),
        });
        let sends = Sends::new(store.clone(), world.stopped.clone());
        let adapter =
            RunnerHeadAdapter::new(store.clone(), sends.clone()).with_head_catalog(catalog.clone());
        let registry = DriverRegistry::new(
            store.clone(),
            world.clone(),
            world.clone(),
            world.clone(),
            world.clone(),
            world.clone(),
            world.clone(),
            Arc::new(adapter.clone()),
        );
        Self {
            _scratch: scratch,
            store,
            world,
            registry,
            sends,
            adapter,
            catalog,
        }
    }

    pub fn binding(&self) -> RunnerHeadBinding {
        self.store.runner_head_binding(HEAD).unwrap().unwrap()
    }

    /// Receipts that reached the inbox for a send already settled another way.
    pub fn alarms(&self) -> i64 {
        self.connection()
            .query_row("SELECT count(*) FROM inbox_alarm", [], |r| r.get(0))
            .unwrap()
    }

    /// The state of a notice to the person, if it was ever sent.
    pub fn person_notice(&self, key: &str) -> Option<String> {
        self.connection()
            .query_row("SELECT state FROM user_notice WHERE key=?1", [key], |r| {
                r.get(0)
            })
            .optional()
            .unwrap()
    }

    /// Changes whenever anybody committed something to the store.
    pub fn data_version(&self, conn: &rusqlite::Connection) -> i64 {
        conn.query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap()
    }

    pub fn connection(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self._scratch.join("store.db")).unwrap()
    }

    pub fn held(&self) -> bool {
        self.store
            .inbox_move_hold_active(&InboxTarget::Head(HEAD.into()))
            .unwrap()
    }

    /// Drive a switch until its driver has nothing left to do, starting a new
    /// driver whenever the world stopped the last one.
    pub async fn drive(&self, id: &str, after_a_stop: impl Fn(&Self)) {
        while self.drive_to_stop(id).await {
            after_a_stop(self);
        }
    }

    pub async fn drive_to_stop(&self, id: &str) -> bool {
        let mut task = self
            .registry
            .spawn_or_signal(id)
            .expect("one driver per switch");
        tokio::select! {
            done = &mut task => {
                done.unwrap();
                false
            }
            _ = self.world.stopped.notified() => {
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
                true
            }
        }
    }

    pub fn assert_running_only(&self, session: &str) {
        for (name, chat) in &self.world.state().chats {
            assert!(!chat.staged, "{name} was left staged");
            assert_eq!(chat.left, name != session, "{name}");
            assert!(name != session || chat.frozen_by.is_none(), "{name}");
        }
        assert_eq!(self.binding().native_session, session);
        assert_eq!(
            self.binding().runner_module,
            runner_module(&self.binding().harness)
        );
        assert!(!self.held());
    }
}

pub fn model() -> Value {
    json!({"provider": "anthropic", "model": "test"})
}
