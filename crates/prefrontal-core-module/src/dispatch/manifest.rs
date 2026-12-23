use std::collections::HashSet;

use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use super::{
    agent_hire, agent_purpose, agent_supervisor, artifact_range, ask, ask_render, board,
    board_render, knowhow, op, peer_messages, peer_render, persona_authoring, rooms, rooms_render,
    work_graph, work_output_render,
};

pub fn manifest_operations() -> Vec<ManagementOperation> {
    let mut ops = Vec::new();
    ops.push(op(agent_hire::OP, ManagementOperationKind::Mutate));
    ops.extend(
        persona_authoring::OPERATIONS
            .into_iter()
            .map(|(name, kind)| op(name, kind)),
    );
    ops.push(op(agent_purpose::OP, ManagementOperationKind::Mutate));
    ops.push(op(agent_supervisor::OP, ManagementOperationKind::Mutate));
    ops.extend(crate::agent_registry_ops::operations());
    ops.extend(work_graph::operations());
    ops.extend(prefrontal_core_module::attachments::advertised_operations());
    ops.extend(prefrontal_core_module::artifacts_v2::operations());
    ops.extend(prefrontal_core_module::content_lists::operations());
    ops.extend(artifact_range::operations());
    ops.extend(prefrontal_core_module::harness_controls::operations());
    ops.extend(peer_messages::operations());
    ops.extend(ask::operations());
    ops.push(op("notice.list", ManagementOperationKind::Query));
    for name in [
        "notice.read",
        "notice.dismiss",
        "notice.mute",
        "notice.unmute",
    ] {
        ops.push(op(name, ManagementOperationKind::Mutate));
    }
    ops.extend(ask_render::operations());
    ops.extend(prefrontal_core_module::athena_render::operations());
    ops.extend(board::operations());
    ops.extend(board_render::operations());
    ops.extend(peer_render::operations());
    ops.extend(rooms::operations());
    ops.extend(rooms_render::operations());
    ops.extend(work_output_render::operations());
    ops.extend(knowhow::operations());
    ops.extend(prefrontal_core_module::reviews::operations());
    ops.extend(prefrontal_core_module::wake_ops::operations());
    ops.extend(prefrontal_core_module::policy_ops::operations());
    ops.push(op("llm.oneshot", ManagementOperationKind::Mutate));
    ops.push(op("store.vacuum", ManagementOperationKind::Mutate));

    // A domain's advertised operations can overlap with another registration.
    // Keep the first definition for each wire name.
    let mut names = HashSet::new();
    ops.retain(|operation| names.insert(operation.name.clone()));
    ops
}
