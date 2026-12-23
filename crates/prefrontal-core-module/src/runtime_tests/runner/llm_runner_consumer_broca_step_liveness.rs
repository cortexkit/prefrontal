use crate::llm_runner_consumer::{
    broca_generation_tests::consumer_with_description, broca_role_describe_0_3_261::compare_pair,
};
use serde_json::json;

#[tokio::test]
async fn step_liveness_describe_keeps_worker_and_head_capability_reads_compatible() {
    // The captures are all run.status. Model the advertised change on a captured description.
    let [_, before] = super::llm_runner_consumer_broca_describe_step_events::pair();
    let mut after = before.clone();
    let groups = after["capabilities"].as_array_mut().unwrap();
    let run_status = groups
        .iter()
        .position(|group| group == "run_status")
        .unwrap();
    groups.insert(run_status + 1, json!("step_liveness"));

    let reader = consumer_with_description(b"", &serde_json::to_vec(&after).unwrap());
    let reply = reader.read_role_description().await.unwrap();
    assert_eq!(reply, after);
    reader.require_plans_admission().await.unwrap();
    assert!(reader.mode3_feature_advertised("step_liveness").await);

    let accepted = crate::runner_head_runtime::check_runner_head_describe("broca", Ok(reply))
        .expect("an additive capability must not fail Broca head admission");
    assert!(crate::runner_head::declares_group(
        &accepted,
        "step_liveness"
    ));
    assert_eq!(
        crate::runner_head_runtime::runner_capabilities(&before),
        crate::runner_head_runtime::runner_capabilities(&accepted),
    );

    let mut diffs = Vec::new();
    compare_pair(
        &mut diffs,
        "step_liveness",
        &before,
        &accepted,
        &["step_liveness"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
}
