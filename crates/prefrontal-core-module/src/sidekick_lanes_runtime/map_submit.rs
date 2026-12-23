use super::*;

impl ManagerRuntime {
    /// Serve one `submit` call from the Broca session `route_session`. Map and
    /// explore sessions share the `submit` tool name, so the session binding
    /// core registered when it opened that session tells core which lane
    /// serves the call. For map, authorization precedes content for every
    /// range, and outside-root items never reach a content read. The first
    /// submit with invalid items returns them with reasons as an error; the
    /// next submit keeps valid excerpts and lists remaining invalid items with
    /// their reasons. No invalid bytes reach the reply. For explore, the citation
    /// check runs inside this handler against the task's own reads: the first
    /// failing submit gets its failures back as the tool result in the same
    /// run, and the next submit is always accepted with remaining failures
    /// added as the caller note.
    pub async fn sidekick_map_submit_call(
        &self,
        route_session: &str,
        arguments: Value,
    ) -> Result<String, String> {
        use crate::sidekick::lanes::map as map_lane;
        let session = crate::llm_runner_consumer::unwrap_broca_session(route_session);
        let Some(tools) = self.sidekick_tools.get(session) else {
            return Err(format!(
                "submit is served only to sidekick sessions core opens; session {session} is not one"
            ));
        };
        self.store
            .save_sidekick_lane_submit(session, &arguments.to_string())
            .map_err(|e| e.to_string())?;
        *tools.submitted.lock().unwrap_or_else(|e| e.into_inner()) = Some(arguments.clone());
        if tools.lane == Lane::Explore {
            return self
                .sidekick_explore_submit_call(session, &tools, arguments)
                .await;
        }
        let root = tools.root.clone();
        let items = map_lane::decode_submit(&arguments)
            .map_err(|reason| format!("invalid submit: {reason}"))?;
        let budget = tools.default_map_tokens;
        let already_rejected = tools
            .map_rejected
            .swap(true, std::sync::atomic::Ordering::SeqCst);
        if !already_rejected {
            match map_lane::handle_first_submit(&root, &items, budget) {
                map_lane::SubmitOutcome::Accepted { answer, .. } => Ok(answer),
                map_lane::SubmitOutcome::Rejected { errors } => {
                    let listed = errors
                        .iter()
                        .map(|item| format!("- {item}"))
                        .collect::<Vec<_>>()
                        .join("\n");
                    Err(format!(
                        "submit rejected:\n{listed}\nFix the listed ranges and call submit again in this run."
                    ))
                }
            }
        } else {
            let (answer, _) = map_lane::handle_second_submit(&root, &items, budget);
            Ok(answer)
        }
    }
}
