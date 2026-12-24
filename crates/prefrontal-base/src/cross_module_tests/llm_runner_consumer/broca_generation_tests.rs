use crate::llm_runner_consumer::broca_generation_tests::consumer;
use crate::llm_runner_consumer::*;
use std::path::Path;

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0748_bodies_project_but_legacy_envelopes_are_refused() {
    use crate::broca_contract_0748_fixtures as samples;
    for bytes in [samples::DEFAULT_READ, samples::DISPLAY_READ] {
        let core = consumer(bytes);
        let root = Path::new("/synthetic");
        assert!(core
            .read_page(root, "display-facts", None, 200)
            .await
            .is_err());
        assert!(core.read_snapshot(root, "display-facts").await.is_err());
        assert!(core.read(root, "display-facts").await.is_err());
        let page = page_from_inline_fixture(samples::result(bytes)).unwrap();
        assert_eq!(page.messages.len(), 4);
        let snapshot = read_snapshot_from_page(page.clone());
        assert_eq!(snapshot.messages.len(), 4);
        let messages = snapshot.messages;
        assert!(crate::finalization_contract::latest_mason_result_since(&messages, 0).is_none());
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&messages),
            None
        );
        let scratch = prefrontal_core_store::ScratchDir::new("broca-contract-display-facts");
        assert!(crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page).is_empty());
    }
}
