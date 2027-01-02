//! The capabilities prefrontal declares in its daemon catalog entry.

use super::*;

pub(crate) const PROJECT_IDENTITY_CAPABILITY: &str = "project-identity/v1";

/// Registry-enabled processes require Entorhinal before routes can open.
/// Disabled processes never call it and must not wait for its registration.
pub(crate) fn capability_declarations(projects_registry_enabled: bool) -> CapabilityDeclarations {
    CapabilityDeclarations {
        // Prefrontal advertises flow-scopes/v1 so an installed flow can reach the few
        // read ops that are written for a flow scope (today only
        // diagnostics.findings). The capability promises flow-correct handling for
        // every scoped op, so the promise is kept by refusal rather than by hope:
        // crate::flow_scope_gate admits a flow-carried scope for an explicit
        // allowlist and answers every other op with flow_scope_not_supported.

        // Entorhinal, the agent identity registry, admits session liveness from
        // agent hosts and session registration from hosts or orchestrators.
        // Prefrontal hosts and orchestrates agent sessions, so it advertises both.
        provides: vec![
            subc_protocol::peer::OPERATOR_APP_CAPABILITY.to_string(),
            subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.to_string(),
            subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY.to_string(),
            subc_protocol::scope::SCOPE_FEDERATED_CAPABILITY.to_string(),
            cortexkit_role_tool_display::WAKE_RECORD_WRITER_CAPABILITY.to_string(),
            cortexkit_role_tool_provider::PROVIDES.to_string(),
            prefrontal_core_module::call_keepalive::CAPABILITY.to_string(),
            "call-yield/v1".into(),
            "stop-session/v1".into(),
            cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT.to_string(),
            "call-modes/v1".to_string(),
            prefrontal_core_module::codemode_head::CAPABILITY.to_string(),
            prefrontal_core_module::scope_owner::FLOW_SCOPES_CAPABILITY.to_string(),
            prefrontal_core_module::scope_owner::FLOW_IDENTITY_SCOPES_CAPABILITY.to_string(),
            "agent-host/v1".to_string(),
            "agent-orchestrator/v1".to_string(),
            prefrontal_base::awaited_work::AWAITED_WORK_CARD.to_string(),
            "flow-digest-replace-key/v1".to_string(),
            // sink.digest accepts `withdraw: true` with a replace_key; Basal sends
            // it only to a core advertising this.
            "flow-digest-withdraw/v1".to_string(),
            // sink.digest accepts `flow_title`, the readable name of the flow. Requests
            // are strict, so the flow service sends it only to a core advertising this.
            "flow-digest-title/v1".to_string(),
            // `plugin_access_changed` may report the person's answer to a request
            // for more access (causes `access_added` and `access_declined`). An
            // older core refuses the event, so Service Connections checks this first.
            "plugin-access-requests/v1".to_string(),
            // `persona.read` takes an installed catalog persona, `persona.save`
            // and `persona.preview` take a fork with changes, and
            // `agent.configuration` lists what a new persona may name.
            "persona-authoring/v2".to_string(),
            "agent-persona-pending/v1".to_string(),
            // `import.start` takes a project without `head`: its memories and notes
            // come over without a chat. An older core refuses such a project.
            "import-knowledge-only/v1".to_string(),
            // `import.start` accepts `oldProjects` for a project's old Magic Context
            // ids and `import.project` forwards them as `old_projects`.
            "import-old-projects/v1".to_string(),
            // `import.start` accepts `service_tier` in a chat's `model`.
            "import-model-service-tier/v1".to_string(),
            "quick-session-without-project/v1".to_string(),
            // Refusals of an app's changing operations carry `causes`; those of `persona.*`
            // only if the request names `causes/v1` in `clientFeatures`. An older core
            // refuses that member, so an app checks this first.
            "refusal-causes/v1".to_string(),
            // `persona.publish_prepare` accepts `changes`, the entries for the release's
            // changelog. An older core refuses that member.
            "persona-release-changes/v1".to_string(),
            "worker-control/v1".to_string(),
            "end-account-wait/v1".to_string(),
            prefrontal_core_module::flow_wait_resolve::CAPABILITY.to_string(),
            "flow-room-post/v1".to_string(),
            "flow-notice/v1".to_string(),
            "mail-notices/v1".to_string(),
            "flow-instances-without-end/v1".to_string(),
            "flow-owner-notice/v1".to_string(),
            prefrontal_core_module::flow_owner_notice::UNDECIDED_CAPABILITY.to_string(),
            prefrontal_core_module::flow_owner_cards::CAPABILITY.to_string(),
            // A module may create artifacts for the Alfonso on its route's head scope.
            prefrontal_core_module::artifacts_v2::MODULE_MAKER_CAPABILITY.to_string(),
            prefrontal_core_module::artifacts_v2::MODULE_READER_CAPABILITY.to_string(),
            "doctor/v1".to_string(),
            // Lists and removes what the person allowed modules to do with chats.
            prefrontal_core_module::module_permissions::CAPABILITY.to_string(),
            // An authenticated operator can read an ask routed to a supervising agent and
            // its attachments with `with_recipient: true`, without gaining write access.
            "ask-recipient/v1".to_string(),
            // agent.person_wrote ends a Fonso's Sleep when the person writes to
            // its chat. Chat Views calls it instead of dnd.clear.
            "person-wrote/v1".to_string(),
            cortexkit_role_user_commands::PROVIDES.to_string(),
        ]
        .into_iter()
        .chain(prefrontal_core_module::catalog_generation::CONSUMER_CAPABILITIES.map(str::to_owned))
        .chain([
            // Sidekick program calls return through core's read-only run relay.
            prefrontal_core_module::scope_owner::WORKER_RUNS_CAPABILITY.to_string(),
            // Modules use inbox.post and inbox.withdraw for head and worker inboxes.
            cortexkit_role_agent_inbox::PROVIDES.to_string(),
            cortexkit_role_agent_data::PROVIDES.to_string(),
            // The shell provider puts a worker's sandbox-escape request to the
            // worker's head through worker.escape_* only where core declares this.
            prefrontal_base::worker_escape::CAPABILITY.to_string(),
            // A module that serves a session may ask whom it belongs to.
            prefrontal_base::session_description::PROVIDES.to_string(),
            "session-rename/v1".to_string(),
            // The inbox takes over the words of a finished voice call, so the module
            // that led the call no longer sends them itself.
            prefrontal_core_module::inbox::voice_call::CAPABILITY.to_string(),
            prefrontal_core_module::inbox::chat::SENDER_ROLE_CAPABILITY.to_string(),
            prefrontal_core_module::inbox::chat::REVOKE_CAPABILITY.to_string(),
            // Chat Views passes a person's deletion of a kept part to the chat's owner.
            app_operation::chat_commands::kept_parts::CAPABILITY.to_string(),
        ])
        .chain(
            prefrontal_core_module::forwarding_provider::tool_display::SERVE_TOOL_VIEWS
                .then(|| "tool-views/v1".to_owned()),
        )
        .chain(projects_registry_enabled.then(|| "project-folder-follow/v1".to_owned()))
        .collect(),
        requires: {
            let mut needs = Vec::new();
            if projects_registry_enabled {
                needs.push(CapabilityRequirement {
                    capability: PROJECT_IDENTITY_CAPABILITY.to_string(),
                    need: CapabilityNeed::Required,
                });
            }
            needs
        },
        must_never_reach: Vec::new(),
    }
}
