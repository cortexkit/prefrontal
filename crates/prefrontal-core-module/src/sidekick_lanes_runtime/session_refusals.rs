use super::*;

/// The absolute paths this session's tools refused to read, from its
/// transcript. An unreadable transcript yields none.
pub(super) async fn session_refusals(
    shared: &Shared,
    root: &Path,
    session: &str,
    evidence: &explore_evidence::Memo,
) -> Vec<PathBuf> {
    let result = shared
        .wait(
            "session_refusals_timeout",
            session,
            SESSION_READS_TIMEOUT,
            async {
                let consumer = shared
                    .manager
                    .work
                    .llm_runner_consumer_for_session(session)
                    .await
                    .map_err(|error| error.message)?;
                explore_evidence::refused(
                    root,
                    evidence,
                    |from| {
                        crate::bus::broca_run_events::read_as(
                            "sidekick_evidence",
                            consumer.read_page(root, session, Some(from), TRANSCRIPT_PAGE),
                        )
                    },
                    async {
                        tokio::time::timeout(
                            TURN_POLL_TIMEOUT,
                            consumer.session_head(root, session),
                        )
                        .await
                        .ok()
                        .and_then(Result::ok)
                    },
                )
                .await
                .map_err(|error| error.to_string())
            },
        )
        .await;
    match result {
        Ok(Ok(paths)) => paths,
        result => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] sidekick request={} session={session}: session_refusals_failed: {result:?}", shared.request_id);
            Vec::new()
        }
    }
}
