use async_trait::async_trait;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::user_notice::UserNoticeContent;
use tokio::sync::{mpsc, oneshot};

use super::*;

pub(super) enum Call {
    Freeze(oneshot::Sender<CallResult<Freeze>>),
    Wrap(oneshot::Sender<CallResult<Answer<WrapUpStart, WrapUpRefusal>>>),
    Watch(oneshot::Sender<CallResult<Box<dyn SummarizerWatch>>>),
    Read(oneshot::Sender<CallResult<SummarizerRead>>),
    Translate(
        TranslateRequest,
        oneshot::Sender<CallResult<Answer<Translation, TranslateRefusal>>>,
    ),
    Import(
        ImportRequest,
        oneshot::Sender<CallResult<Answer<MoveList, ImportRefusal>>>,
    ),
    Check(MoveRequest, oneshot::Sender<CallResult<MoveCheck>>),
    Release(Chat, oneshot::Sender<CallResult<Answer<Release, Refused>>>),
    Abort(oneshot::Sender<CallResult<Answer<(), Refused>>>),
    CopySession(
        CodeHistoryRequest,
        oneshot::Sender<CallResult<CodeHistoryCopy>>,
    ),
    Run(MoveRequest, oneshot::Sender<CallResult<MoveRun>>),
    View(
        String,
        InstallViewRequest,
        oneshot::Sender<CallResult<Answer<(), Refused>>>,
    ),
    Commit(oneshot::Sender<CallResult<()>>),
    Compose(RunnerHeadBinding, oneshot::Sender<CallResult<ComposedPlan>>),
    FirstSend(
        RunnerHeadBinding,
        FirstSend,
        oneshot::Sender<CallResult<Answer<serde_json::Value, Refused>>>,
    ),
    Register(RunnerHeadBinding, oneshot::Sender<CallResult<()>>),
    EndBinding(RunnerHeadBinding, oneshot::Sender<CallResult<()>>),
    ReleaseSource(oneshot::Sender<CallResult<Answer<Release, Refused>>>),
    PersonNotice(String, UserNoticeContent, oneshot::Sender<CallResult<()>>),
    AlfonsoNotice(String, oneshot::Sender<CallResult<()>>),
}

pub(super) struct Fake(pub mpsc::UnboundedSender<Call>);

impl Fake {
    async fn call<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<CallResult<T>>) -> Call,
    ) -> CallResult<T> {
        let (reply, receive) = oneshot::channel();
        self.0.send(make(reply)).map_err(|_| transport_lost())?;
        receive.await.unwrap_or_else(|_| Err(transport_lost()))
    }
}

#[async_trait]
impl Aft for Fake {
    async fn copy_session(&self, request: &CodeHistoryRequest) -> CallResult<CodeHistoryCopy> {
        self.call(|reply| Call::CopySession(request.clone(), reply))
            .await
    }
}

pub(super) struct QuietWatch;

#[async_trait]
impl SummarizerWatch for QuietWatch {
    async fn next(&mut self) -> CallResult<bool> {
        std::future::pending().await
    }
}

#[async_trait]
impl Thalamus for Fake {
    async fn freeze(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<Freeze> {
        assert_eq!((switch_id, source.native_session.as_str()), (ID, OLD));
        self.call(Call::Freeze).await
    }

    async fn translate(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
        request: &TranslateRequest,
    ) -> CallResult<Answer<Translation, TranslateRefusal>> {
        assert_eq!((switch_id, source.native_session.as_str()), (ID, OLD));
        self.call(|reply| Call::Translate(request.clone(), reply))
            .await
    }

    async fn abort(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<Answer<(), Refused>> {
        assert_eq!((switch_id, source.native_session.as_str()), (ID, OLD));
        self.call(Call::Abort).await
    }

    async fn install_view(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
        session_id_new: &str,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        check_source(switch_id, &Chat::from(source));
        self.call(|reply| Call::View(session_id_new.into(), request.clone(), reply))
            .await
    }

    async fn release_source(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<Answer<Release, Refused>> {
        check_source(switch_id, &Chat::from(source));
        self.call(Call::ReleaseSource).await
    }
}

/// These tests drive copy switches, which must never use a sealed call.
#[async_trait]
impl SealedRunner for Fake {
    async fn end_account_wait(&self, _: &str, _: &RunnerHeadBinding) -> CallResult<bool> {
        Ok(false)
    }

    async fn sealed_stores(&self, _: &str, _: &str) -> CallResult<Option<SealedStores>> {
        panic!("a running copy switch asked what a runner declares")
    }

    async fn needed_formats(&self, _: &RunnerHeadBinding) -> CallResult<Option<Formats>> {
        panic!("a running copy switch asked what its chat needs")
    }

    async fn freeze_sealed(
        &self,
        _: &RunnerHeadBinding,
        _: &SealedFreezeRequest,
    ) -> CallResult<Answer<SealedFreeze, Refused>> {
        panic!("a copy switch sent a sealed freeze")
    }

    async fn export_sealed(
        &self,
        _: &RunnerHeadBinding,
        _: &SealedExportRequest,
    ) -> CallResult<Answer<MovePackage, Refused>> {
        panic!("a copy switch sent a sealed export")
    }

    async fn import_sealed(
        &self,
        _: &SealedImportRequest,
    ) -> CallResult<Answer<SealedImport, Refused>> {
        panic!("a copy switch sent a sealed import")
    }

    async fn abort_sealed(&self, _: &Chat, _: &SealedMoveCall) -> CallResult<Answer<(), Refused>> {
        panic!("a copy switch sent a sealed abort")
    }

    async fn install_sealed_view(
        &self,
        _: &str,
        _: &Chat,
        _: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        panic!("a copy switch installed a sealed view")
    }

    async fn release_package(
        &self,
        _: &RunnerHeadBinding,
        _: &str,
    ) -> CallResult<Answer<(), Refused>> {
        panic!("a copy switch released a package")
    }

    async fn leave(
        &self,
        _: &RunnerHeadBinding,
        _: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>> {
        panic!("a copy switch left its source")
    }
}

#[async_trait]
impl MagicContext for Fake {
    async fn follows_sealed_history(&self) -> CallResult<bool> {
        panic!("a running copy switch asked what Magic Context declares")
    }

    async fn wrapup_start(
        &self,
        switch_id: &str,
        chat: &Chat,
    ) -> CallResult<Answer<WrapUpStart, WrapUpRefusal>> {
        check_source(switch_id, chat);
        self.call(Call::Wrap).await
    }

    async fn summarizer_watch(
        &self,
        switch_id: &str,
        chat: &Chat,
    ) -> CallResult<Box<dyn SummarizerWatch>> {
        check_source(switch_id, chat);
        self.call(Call::Watch).await
    }

    async fn summarizer_read(&self, switch_id: &str, chat: &Chat) -> CallResult<SummarizerRead> {
        check_source(switch_id, chat);
        self.call(Call::Read).await
    }

    async fn move_check(&self, request: &MoveRequest) -> CallResult<MoveCheck> {
        check_source(&request.switch_id, &request.source);
        self.call(|reply| Call::Check(request.clone(), reply)).await
    }

    async fn move_run(&self, request: &MoveRequest) -> CallResult<MoveRun> {
        check_source(&request.switch_id, &request.source);
        self.call(|reply| Call::Run(request.clone(), reply)).await
    }
}

#[async_trait]
impl ModelRunner for Fake {
    async fn import(&self, request: &ImportRequest) -> CallResult<Answer<MoveList, ImportRefusal>> {
        assert_eq!(request.import_id, ID);
        self.call(|reply| Call::Import(request.clone(), reply))
            .await
    }

    async fn release(
        &self,
        switch_id: &str,
        destination: &Chat,
    ) -> CallResult<Answer<Release, Refused>> {
        assert_eq!(switch_id, ID);
        self.call(|reply| Call::Release(destination.clone(), reply))
            .await
    }

    async fn install_view(
        &self,
        switch_id: &str,
        destination: &Chat,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        assert_eq!((switch_id, destination.runner.as_str()), (ID, "broca"));
        self.call(|reply| Call::View(destination.session.clone(), request.clone(), reply))
            .await
    }
}

#[async_trait]
impl Start for Fake {
    async fn input_limit(&self, _: &str, _: &serde_json::Value) -> Option<u64> {
        panic!("a copy switch asked for the input limit")
    }

    async fn plans_compaction(&self, _: &RunnerHeadBinding) -> CallResult<bool> {
        panic!("a copy switch asked whether the new session gets a compaction provider")
    }

    async fn commit_thalamus(&self, switch_id: &str) -> CallResult<Commit> {
        assert_eq!(switch_id, ID);
        self.call(Call::Commit).await.map(|()| Commit::Committed)
    }

    async fn compose_broca(
        &self,
        switch_id: &str,
        staged: &RunnerHeadBinding,
    ) -> CallResult<ComposedPlan> {
        assert_eq!(switch_id, ID);
        self.call(|reply| Call::Compose(staged.clone(), reply))
            .await
    }

    async fn first_send(
        &self,
        pinned: &RunnerHeadBinding,
        request: &FirstSend,
    ) -> CallResult<Answer<serde_json::Value, Refused>> {
        self.call(|reply| Call::FirstSend(pinned.clone(), request.clone(), reply))
            .await
    }

    async fn register(&self, switch_id: &str, destination: &RunnerHeadBinding) -> CallResult<()> {
        assert_eq!(switch_id, ID);
        self.call(|reply| Call::Register(destination.clone(), reply))
            .await
    }

    async fn end_binding(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<()> {
        assert_eq!(switch_id, ID);
        self.call(|reply| Call::EndBinding(source.clone(), reply))
            .await
    }
}

#[async_trait]
impl Notices for Fake {
    async fn person_stuck(
        &self,
        switch_id: &str,
        episode: i64,
        content: UserNoticeContent,
    ) -> CallResult<()> {
        assert!(content.title.ends_with(" stopped halfway."));
        self.call(|reply| {
            Call::PersonNotice(format!("{switch_id}:stuck:{episode}"), content, reply)
        })
        .await
    }

    async fn person_waiting(&self, switch_id: &str, content: UserNoticeContent) -> CallResult<()> {
        self.call(|reply| Call::PersonNotice(format!("{switch_id}:waiting"), content, reply))
            .await
    }

    async fn alfonso_done(&self, agent: &str, key: &str, text: &str) -> CallResult<()> {
        assert_eq!((agent, text), (HEAD, "The person moved you to another harness. Your conversation came with you, so carry on where you left off."));
        self.call(|reply| Call::AlfonsoNotice(key.into(), reply))
            .await
    }

    async fn person_stalled(
        &self,
        switch_id: &str,
        stall: AppSwitchStall,
        content: UserNoticeContent,
    ) -> CallResult<()> {
        self.call(|reply| {
            Call::PersonNotice(
                format!("{switch_id}:{}:person", stall.as_str()),
                content,
                reply,
            )
        })
        .await
    }

    async fn alfonso_stalled(
        &self,
        agent: &str,
        _stall: AppSwitchStall,
        key: &str,
        _text: &str,
    ) -> CallResult<()> {
        assert_eq!(agent, HEAD);
        self.call(|reply| Call::AlfonsoNotice(key.into(), reply))
            .await
    }
}

fn check_source(switch_id: &str, chat: &Chat) {
    assert_eq!(
        (
            switch_id,
            chat.harness.as_str(),
            chat.session.as_str(),
            chat.runner.as_str()
        ),
        (ID, "opencode2", OLD, "thalamus-harness")
    );
}
