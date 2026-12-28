//! While a head moves to another chat program, both runners act under its scope.

use super::*;
use crate::llm_runner_consumer::THALAMUS_MODULE_ID as THALAMUS_HARNESS;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

/// Whether the head's published record lets `module` open routes to any module.
async fn reaches_every_module(fixture: &Fixture, module: &str) -> bool {
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    let mut set = owner.read_set(100).unwrap();
    owner.decorate_set(&mut set).await.unwrap();
    let head = set
        .iter()
        .find(|record| record.attributes.agent_id.as_deref() == Some("head"))
        .unwrap();
    head.carriers
        .iter()
        .any(|carrier| carrier.principal == reserved(module) && carrier.targets.is_none())
}

#[tokio::test]
async fn a_staged_destination_runner_carries_the_scope_before_the_move_commits() {
    for (from, to) in [
        (("broca", BROCA), ("claude-code", THALAMUS_HARNESS)),
        (("claude-code", THALAMUS_HARNESS), ("broca", BROCA)),
    ] {
        let fixture = Fixture::new("switch-carriers");
        // Staging the scope has already changed the head's program.
        fixture.add_head("head", to.0, "ses_new");
        fixture.sql(
            "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                 model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
             VALUES('head',?1,?2,'ses_old','/fixture','{}','{}','old-plan',1,1)",
            &[from.1, from.0],
        );
        let binding = |(harness, runner): (&str, &str), session: &str| {
            json!(RunnerHeadBinding {
                agent_id: "head".into(),
                runner_module: runner.into(),
                harness: harness.into(),
                native_session: session.into(),
                project_root: "/fixture".into(),
                model: json!({}),
                plan: json!({}),
                plan_identity: "plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            })
            .to_string()
        };
        fixture.sql(
            "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                 target_harness,target_model_json,destination_binding_json,origin)
             VALUES('switch','head',?1,0,?2,'{}',?3,'app')",
            &[&binding(from, "ses_old"), to.0, &binding(to, "ses_new")],
        );
        let modules = |fixture: &Fixture| {
            let mut modules = fixture.store().runner_head_carrier_modules("head").unwrap();
            modules.sort();
            modules
        };
        assert_eq!(modules(&fixture), [from.1], "nothing is staged yet");

        fixture.sql("UPDATE runner_head_harness_switch SET scope_staged=1", &[]);
        assert_eq!(modules(&fixture), [BROCA, THALAMUS_HARNESS]);
        assert!(
            reaches_every_module(&fixture, to.1).await,
            "{} fetches the new chat's tools",
            to.1
        );
    }
}
