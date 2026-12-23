use super::*;

#[test]
fn core_manifest_declares_routing_consumers_for_every_census_site() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    let slot = manifest
        .role_declarations
        .get(cortexkit_role_routing::ROLE_DECLARATIONS_KEY)
        .expect("core declares routing/v1 consumers");
    let declarations = cortexkit_role_routing::parse_consumer_declarations_serving(
        &Value::Object(slot.clone()),
        &[
            cortexkit_role_routing::capabilities::CONSUMER_DECLARATIONS,
            cortexkit_role_routing::capabilities::CONSUMER_PRIORITY,
            cortexkit_role_routing::capabilities::SELECT_WORKLOAD,
            cortexkit_role_routing::capabilities::CONSUMER_TITLES,
        ],
    )
    .expect("core routing declaration satisfies the live contract schema");
    let mut declared: Vec<String> = declarations
        .consumers
        .iter()
        .map(|consumer| consumer.name.clone())
        .collect();
    declared.sort();
    let expected: Vec<String> = super::CORE_ROUTING_CONSUMERS
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        declared, expected,
        "manifest role_declarations[routing/v1] must equal CORE_ROUTING_CONSUMERS"
    );
    // These panel sends share the round-zero request builder and use its Athena consumer.
    let panel_builders = [
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:select_round_zero_panel",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:probe_package_ceiling",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:enter_fanout_with_panel",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:routed_member_reseat",
        "crates/prefrontal-campaign/src/spec/runtime/mint.rs:select_spec_mint_only_route",
        "crates/prefrontal-campaign/src/spec/runtime/wall_roster.rs:preflight_wall_roster",
    ];
    // Multiple targets at the lane builder describe its shared parent and
    // each lane. Retry and revalidation builders replay the consumer from a
    // stored task's routing record. Legacy names can remain in stored records;
    // core_oneshot_route_input forwards its caller's argument.
    let migrations = [
        // Probe routing was introduced under its rooted name, so its old and
        // new names are the same.
        (
            prefrontal_core::module_name!(".scenario"),
            "crates/prefrontal-core-module/src/scenario_routing.rs:scenario_route_input",
            prefrontal_core::module_name!(".scenario"),
        ),
        (
            "lab",
            "crates/prefrontal-campaign/src/campaign/scaffolding.rs:create_rerouted_sidekick_successor",
            prefrontal_core::module_name!(".lab"),
        ),
        (
            "athena.gather",
            "crates/prefrontal-campaign/src/campaign/scaffolding.rs:create_rerouted_sidekick_successor",
            prefrontal_core::module_name!(".athena.gather"),
        ),
        (
            "athena",
            "crates/prefrontal-campaign/src/consult/runtime/seating.rs:first_uncooled_runner_up",
            prefrontal_core::module_name!(".athena"),
        ),
        (
            "athena",
            "crates/prefrontal-campaign/src/consult/runtime/chair_credit.rs:synthesizer_route_input",
            prefrontal_core::module_name!(".athena.synthesizer"),
        ),
        (
            "athena",
            "crates/prefrontal-campaign/src/consult/runtime/attempts.rs:prepare_classify_attempt",
            prefrontal_core::module_name!(".athena.classifier"),
        ),
        (
            "athena.gather",
            "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_gather_attempt",
            prefrontal_core::module_name!(".athena.gather"),
        ),
        (
            "athena.gather",
            "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_merge_gather_attempt",
            prefrontal_core::module_name!(".athena.gather"),
        ),
        (
            "core",
            "crates/prefrontal-core-module/src/manager_runtime.rs:author_wake_plan",
            prefrontal_core::module_name!(".wake"),
        ),
        (
            "sidekick",
            "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input",
            prefrontal_core::module_name!(".sidekick"),
        ),
        (
            "sidekick",
            "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input",
            prefrontal_core::module_name!(".sidekick.explore"),
        ),
        (
            "sidekick",
            "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input",
            prefrontal_core::module_name!(".sidekick.map"),
        ),
        (
            "sidekick",
            "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input",
            prefrontal_core::module_name!(".sidekick.review"),
        ),
        (
            "athena.gather",
            "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_evidence_regather_route_input",
            prefrontal_core::module_name!(".athena.gather"),
        ),
        (
            "athena",
            "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_refused_reseat_slots",
            prefrontal_core::module_name!(".athena"),
        ),
        (
            "mason",
            "crates/prefrontal-base/src/task_lifecycle/service_launch.rs:WorkService::route_unpinned_broca_mason",
            prefrontal_core::module_name!(".mason"),
        ),
        (
            "athena",
            "crates/prefrontal-campaign/src/consult/runtime/seating.rs:round_zero_select_input",
            prefrontal_core::module_name!(".athena"),
        ),
        (
            "athena",
            "crates/prefrontal-campaign/src/consult/runtime/evidence.rs:enforce_include_intake_ceiling",
            prefrontal_core::module_name!(".athena"),
        ),
        (
            "mason",
            "crates/prefrontal-campaign/src/spec/runtime/dispatch.rs:route_spec_slice_worker",
            prefrontal_core::module_name!(".mason"),
        ),
        (
            "mason",
            "crates/prefrontal-core-module/src/work_tool_runtime/run.rs:run",
            prefrontal_core::module_name!(".mason"),
        ),
        (
            "mason",
            "crates/prefrontal-base/src/llm_runner_consumer/service_items.rs:routing_select_input",
            prefrontal_core::module_name!(".mason"),
        ),
        (
            "sidekick",
            "crates/prefrontal-base/src/llm_runner_consumer/service_items.rs:routing_select_input",
            prefrontal_core::module_name!(".sidekick"),
        ),
        (
            "mason",
            "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision",
            prefrontal_core::module_name!(".mason"),
        ),
        (
            "sidekick",
            "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision",
            prefrontal_core::module_name!(".sidekick"),
        ),
        (
            "athena",
            "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision",
            prefrontal_core::module_name!(".athena"),
        ),
        (
            "lab",
            "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision",
            prefrontal_core::module_name!(".lab"),
        ),
        (
            "core",
            "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision",
            prefrontal_core::module_name!(".wake"),
        ),
        (
            "athena",
            "crates/prefrontal-base/src/routing_cooldown.rs:model_reasoning_variants",
            prefrontal_core::module_name!(".athena"),
        ),
        (
            "core",
            "crates/prefrontal-base/src/routing_cooldown.rs:catalog_model_keys",
            prefrontal_core::module_name!(".wake"),
        ),
        (
            "core",
            "crates/prefrontal-base/src/routing_cooldown.rs:available_models_text",
            prefrontal_core::module_name!(".wake"),
        ),
    ]
    .into_iter()
    .chain(panel_builders.map(|site| ("athena", site, prefrontal_core::module_name!(".athena"))))
    .collect::<Vec<_>>();
    // These adapters and retries preserve a consumer chosen at a mapped origin.
    // Keep the list explicit so new forwarding paths still need review.
    let forwarding_sites = [
        "crates/prefrontal-core-module/src/scenario_routing.rs:select_scenario_route",
        "crates/prefrontal-base/src/llm_runner_consumer/service_items.rs:routing_select_input",
        "crates/prefrontal-base/src/llm_runner_consumer/continuation_account.rs:revalidate_worker_account",
        "crates/prefrontal-core-module/src/manager_runtime.rs:core_oneshot_route_input",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_pinned_route",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_pin_only",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_reporting_pin",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_preferred",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_waiting",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_legacy_panel",
        "crates/prefrontal-base/src/sidekick/lanes/retry.rs:failover_route",
        "crates/prefrontal-base/src/sidekick/lanes/retry.rs:next",
        "crates/prefrontal-base/src/sidekick/lanes/retry.rs:reroute_tool_loop",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime/silent_run.rs:reserve_and_move_silent_run",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:prepare_spec_evidence_regather_attempt",
        "crates/prefrontal-campaign/src/consult/runtime/chair_credit.rs:admit_chair_after_credit_refusal",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:admit_consult_route_pin_inner",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:select_synthesizer_route",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::apply_policy_refusal_retry_routing",
        "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs:WorkService::drive_broca_provider_retry",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_mason_launch_pin",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision",
        "crates/prefrontal-base/src/task_lifecycle/service_launch.rs:WorkService::refresh_mason_service_tier",
        "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs:WorkService::drive_quota_model_move",
        "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs:WorkService::reselect_zombie_follow_up_route",
        "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs:WorkService::switch_launch_route_and_prompt",
    ];
    let sites = census_routing_sites();
    assert!(
        !sites.is_empty(),
        "the census must contribute routing sites"
    );
    for site in &sites {
        let origin = [":input:", ":oneshot:", ":send:", ":consumer:"]
            .iter()
            .filter_map(|marker| site.find(marker))
            .min()
            .map(|end| &site[..end])
            .expect("routing census site has a kind");
        assert!(
            migrations.iter().any(|(_, mapped_site, _)| *mapped_site == origin)
                || forwarding_sites.contains(&origin),
            "census site needs a consumer migration or an explicit forwarding classification: {site}"
        );
        if let Some((site, consumer)) = site.split_once(":consumer:") {
            assert!(
                !migrations
                    .iter()
                    .any(|(old, _, new)| *old == consumer && old != new),
                "core must not originate a legacy routing consumer {consumer:?} at {site}"
            );
            assert!(
                migrations
                    .iter()
                    .any(|(_, mapped_site, new)| *new == consumer && *mapped_site == site),
                "unmapped routing consumer {consumer:?} at {site}"
            );
        }
        if site.ends_with(":send:select_panel") || site.ends_with(":send:select_legacy_panel") {
            let site = site.split_once(":send:").unwrap().0;
            // The trait adapter forwards a caller's panel unchanged.
            if site != "crates/prefrontal-base/src/routing_cooldown.rs:select_legacy_panel" {
                assert!(
                    migrations
                        .iter()
                        .any(|(_, mapped_site, _)| *mapped_site == site),
                    "unmapped panel at {site}"
                );
            }
        }
    }
    for site in forwarding_sites {
        assert!(
            sites
                .iter()
                .any(|entry| entry.starts_with(&format!("{site}:"))),
            "forwarding classification references a missing census site: {site}"
        );
    }
    let mut used = std::collections::BTreeSet::new();
    for (old, site, new) in &migrations {
        assert!(
            sites
                .iter()
                .any(|entry| entry.starts_with(&format!("{site}:"))),
            "migration for {old} references a missing census site: {site}"
        );
        assert!(
            declared.iter().any(|name| name == new),
            "{site}: mapped consumer {new} is undeclared"
        );
        let builder: &str = if panel_builders.contains(site) {
            "crates/prefrontal-campaign/src/consult/runtime/seating.rs:round_zero_select_input"
        } else {
            site
        };
        assert!(
            sites.iter().any(|entry| {
                let Some((origin, consumer)) = entry.split_once(":consumer:") else { return false; };
                origin == builder && (consumer == *new
                    // The shared sidekick declaration supplies defaults to
                    // every lane; no request needs to select its parent alone.
                    || (*new == prefrontal_core::module_name!(".sidekick") && consumer.starts_with(prefrontal_core::module_name!(".sidekick."))))
            }),
            "{site}: request builder {builder} must send mapped consumer {new}"
        );
        used.insert((*new).to_owned());
    }
    assert_eq!(
        used.into_iter().collect::<Vec<_>>(),
        declared,
        "every declared consumer must have a census site"
    );
}
