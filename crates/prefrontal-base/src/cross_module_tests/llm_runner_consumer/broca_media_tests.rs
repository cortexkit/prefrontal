use crate::broca_media_samples as samples;
use crate::llm_runner_consumer::*;

#[test]
fn broca_media_stall_source_reads_and_mason_harvest() {
    for (name, answer) in samples::read_answers() {
        let output = answer["messages"][4]["message"]["content"][0]["output"].clone();
        let page = page_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer),
        )
        .unwrap();
        let messages = read_page_to_canonical(page.clone(), &page.lineage_state);
        assert!(crate::worker_liveness::stall_watchdog::in_flight_tool(&messages[..4]).is_some());
        assert!(crate::worker_liveness::stall_watchdog::in_flight_tool(&messages).is_none());
        assert!(crate::finalization_contract::latest_mason_result_since(&messages, 0).is_none());
        let scratch = prefrontal_core_store::ScratchDir::new("broca-media-source-reads");
        assert!(crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page).is_empty());
        let text = crate::sidekick::lanes::reads::result_text(&output, false);
        if name.contains("default") {
            assert_eq!(text, Some(samples::default_tool_text().as_str()));
            samples::assert_no_media_dump(text.unwrap());
        } else {
            assert_eq!(text, None);
        }
    }
}
