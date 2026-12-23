use super::{head_stamp, live_head_agent, storage, CoreState, ErrorBody, RouteContext};
use prefrontal_core_store::work_list::line_excerpt;
use serde_json::{json, Value};

const DAY_MS: i64 = 86_400_000;
const ROW_LIMIT: usize = 20;

pub(super) async fn recent(
    state: &CoreState,
    route: &RouteContext,
    now: i64,
) -> Result<Option<Value>, ErrorBody> {
    let Some(stamp) = head_stamp(route) else {
        return Ok(None);
    };
    let route = route.clone();
    let stamp = stamp.clone();
    let store = state.store.clone();
    let manager = state.manager.clone();
    tokio::task::spawn_blocking(move || {
        let Some(agent) = live_head_agent(&store, &route, &stamp)? else {
            return Ok(None);
        };
        let mut rows = store
            .recent_head_sidekicks(
                &agent,
                &stamp.scope_ref,
                now.saturating_sub(DAY_MS),
                ROW_LIMIT + 1,
            )
            .map_err(storage)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let has_more = rows.len() > ROW_LIMIT;
        rows.truncate(ROW_LIMIT);
        let checkout = crate::sidekick_route::head_answer_checkout(&route, &store);
        let paths = manager.saved_head_sidekick_answers(
            &route.session,
            checkout.as_deref(),
            rows.iter()
                .filter(|row| !row.can_wait)
                .map(|row| row.request_id.clone()),
        );
        let rows: Vec<_> = rows
            .into_iter()
            .map(|row| {
                let state = match row.status.as_str() {
                    "running" | "open" => "running",
                    "answered" | "done" => "done",
                    _ => "failed",
                };
                let mut value = json!({
                    "title": line_excerpt(&row.title, 110),
                    "state": state,
                    "startedAt": row.started_at_ms,
                });
                if row.can_wait {
                    value["handle"] = json!(row.request_id);
                } else if let Some(path) = paths.get(&row.request_id) {
                    value["answerPath"] = json!(path);
                }
                value
            })
            .collect();
        Ok(Some(json!({"rows": rows, "hasMore": has_more})))
    })
    .await
    .map_err(storage)?
}
