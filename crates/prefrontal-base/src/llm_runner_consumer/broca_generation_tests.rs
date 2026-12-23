use super::*;
#[cfg(test)]
use crate::broca_generation_samples as samples;

#[cfg(test)]
#[path = "broca_step_liveness_tests.rs"]
mod broca_step_liveness_tests;

struct CapturedReply {
    reply: Vec<u8>,
    describe: Vec<u8>,
}

pub fn consumer(bytes: &[u8]) -> LlmRunnerConsumer {
    consumer_with_description(bytes, crate::broca_contract_0748_fixtures::DESCRIBES[0].1)
}

pub fn consumer_with_description(bytes: &[u8], describe: &[u8]) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
        reply: bytes.to_vec(),
        describe: crate::broca_contract_0748_fixtures::envelope(describe),
    }))
}

impl RawCallTransport for CapturedReply {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            Ok(match request["method"].as_str().unwrap() {
                "role.describe" => self.describe.clone(),
                "run.status" | "run.result" => self.reply.clone(),
                "session.read" => {
                    assert_eq!(request["params"]["include_display_facts"], true);
                    self.reply.clone()
                }
                method => panic!("unexpected request {method}"),
            })
        })
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_generation_consumer_status_and_result_readers_keep_existing_fields() {
    for &(name, bytes) in samples::SAMPLES {
        let core = consumer(bytes);
        let root = Path::new("/synthetic");
        for status in [
            core.status_snapshot(root, name, Some("sample"))
                .await
                .unwrap(),
            core.status_snapshot_in(root, name, Some("sample"), None)
                .await
                .unwrap(),
            core.prompt_status_snapshot(root, name).await.unwrap(),
            core.run_or_session_status_snapshot(root, name, Some("sample"))
                .await
                .unwrap(),
        ] {
            samples::assert_status(name, &status);
            // No prompt-token total was measured, so existing usage reporting stays absent.
            assert!(
                broca_usage_from_value(status.usage.as_ref()).is_none(),
                "{name}"
            );
        }
        // A status reply has no run_id or final_message and is not a run.result body.
        if name == "run-status.json" {
            continue;
        }
        for result in [
            core.run_result(root, name, "sample").await.unwrap(),
            core.run_result_in(root, name, "sample", None)
                .await
                .unwrap(),
        ] {
            samples::assert_result(name, &result);
            assert!(
                broca_usage_from_value(result.usage.as_ref()).is_none(),
                "{name}"
            );
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0748_consumer_status_and_result() {
    use crate::broca_contract_0748_fixtures as samples;
    let root = Path::new("/synthetic");
    for &(family, result_bytes, status_bytes) in samples::FINISH {
        let run = samples::run_id(result_bytes);
        for bytes in [result_bytes, status_bytes] {
            assert_eq!(samples::result(bytes)["finish"], "length", "{family}");
            let core = consumer(bytes);
            for status in [
                core.status_snapshot(root, family, Some(&run))
                    .await
                    .unwrap(),
                core.status_snapshot_in(root, family, Some(&run), None)
                    .await
                    .unwrap(),
                core.prompt_status_snapshot(root, family).await.unwrap(),
                core.run_or_session_status_snapshot(root, family, Some(&run))
                    .await
                    .unwrap(),
            ] {
                samples::assert_status(&status);
                assert_eq!(status.final_step_finish_reason.as_deref(), Some("length"));
                assert!(status.cut_at_output_limit(), "{family}");
            }
        }
        let core = consumer(result_bytes);
        for result in [
            core.run_result(root, family, &run).await.unwrap(),
            core.run_result_in(root, family, &run, None).await.unwrap(),
        ] {
            samples::assert_result(&result);
            assert_eq!(result.run_id, run);
            // The reader saw the pinned `finish` member the reply carries, so the
            // same value a caller uses to spot a cut reply survives decoding.
            assert_eq!(result.finish_member, Some(serde_json::json!("length")));
            assert!(result_cut_at_output_limit(
                &serde_json::json!({"finish": result.finish_member})
            ));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0748_run_result_keeps_its_finish_member() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(family, result_bytes, status_bytes) in samples::FINISH {
        let core = consumer(result_bytes);
        let run = samples::run_id(result_bytes);
        let result = core
            .run_result(Path::new("/synthetic"), family, &run)
            .await
            .unwrap();
        assert_eq!(result.finish_member, Some(json!("length")), "{family}");
        // The captured status carries both fields; the result carries only `finish`.
        assert_eq!(
            samples::result(status_bytes)["final_step_finish_reason"],
            "length",
            "{family}"
        );
        assert!(
            samples::result(result_bytes)["final_step_finish_reason"].is_null(),
            "{family}"
        );
        let core = consumer(status_bytes);
        let status = core
            .status_snapshot(Path::new("/synthetic"), family, Some(&run))
            .await
            .unwrap();
        assert!(status.cut_at_output_limit(), "{family}");
    }
}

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

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0748_discovery_and_capabilities() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(_, describe) in samples::DESCRIBES {
        let core = consumer_with_description(samples::FINISH[0].1, describe);
        core.prepare_inbox_capabilities().await.unwrap();
        assert_eq!(
            *core.cached_role_description().unwrap(),
            samples::result(describe)
        );
        assert!(core.plans_advertised().await);
        assert!(core.optional_tools_advertised().await);
        assert!(core.step_boundary_cancel_advertised().await);
        for group in samples::CAPABILITIES {
            assert!(core.mode3_feature_advertised(group).await, "{group}");
        }
    }
}

/// The pinned 0.7.48 finish samples: every provider family stores a
/// `length` stop in `run.result.finish` and in
/// `run.status.final_step_finish_reason`. The shared reader must see the cut in
/// both, and must not invent one for a stored run whose step finished normally
/// or whose reply carries no finish member at all.
#[cfg(test)]
#[test]
fn broca_contract_0748_pinned_samples_read_as_cut_only_on_a_length_finish() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(family, result_bytes, status_bytes) in samples::FINISH {
        // `run.result` names the cut in `finish`...
        let result = samples::result(result_bytes);
        assert!(result_cut_at_output_limit(&result), "{family} {result}");
        // ...and `run.status` in `final_step_finish_reason`. Either reply alone
        // tells a caller the run was cut.
        let status = samples::result(status_bytes);
        assert!(status_cut_at_output_limit(&status), "{family} {status}");
        assert!(
            run_cut_at_output_limit(Some(&status), Some(&result)),
            "{family}"
        );
    }
    // The stored shape of a run whose last step finished normally.
    let stopped = serde_json::json!({
        "state": "completed",
        "final_step_finish_reason": "stop",
        "finish": "stop",
    });
    assert!(!run_cut_at_output_limit(Some(&stopped), Some(&stopped)));
    // An older runner that reports no finish member at all.
    let absent = serde_json::json!({"state": "completed", "final_message": {"text": "answer"}});
    assert!(!run_cut_at_output_limit(Some(&absent), Some(&absent)));
    // One reply of a run naming it is enough: run.result alone carries `finish`,
    // and the run_finished unit alone carries `final_step_finish_reason`.
    let cut_result = samples::result(samples::FINISH[0].1);
    assert!(run_cut_at_output_limit(Some(&absent), Some(&cut_result)));
    assert!(run_cut_at_output_limit(
        Some(&serde_json::json!({"final_step_finish_reason": "length"})),
        Some(&absent)
    ));
}
