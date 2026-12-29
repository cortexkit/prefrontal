use super::*;
use prefrontal_core_module::routing_cooldown::{
    pinnable_models::PinnableModelsPage, v1_select_refusal,
};

pub(super) async fn execute(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
) -> Result<ProgramReply, ErrorBody> {
    let root = route
        .caller_project_from_stamp_or_unstamped_route()
        .folder
        .ok_or_else(crate::project_required)?;
    let query = args["query"].as_str();
    let page = state
        .manager
        .routing_recorder()
        .pinnable_models(root, query, args["cursor"].as_str())
        .await
        .map_err(|error| match v1_select_refusal(&error) {
            Some(refusal) => {
                let mut error = ErrorBody::new(refusal.code.as_str(), refusal.message);
                error.detail = Some(Value::Object(refusal.detail));
                error
            }
            None => ErrorBody::new("routing_unavailable", error),
        })?;
    Ok(render(page, query, args["cursor"].is_string()))
}

fn render(page: PinnableModelsPage, query: Option<&str>, paged: bool) -> ProgramReply {
    let count = page.models.len();
    let mut text = match count {
        0 => "No model".to_owned(),
        1 => "1 model".to_owned(),
        _ => format!("{count} models"),
    };
    // A page's count isn't the number of matches.
    if paged || page.next_cursor.is_some() {
        text.push_str(" on this page");
    }
    if let Some(query) = query {
        text.push_str(&format!(" for {}", json!(query)));
    }
    text.push('.');
    if count == 0 && query.is_some() {
        text.push_str(" Try fewer words, such as only the model's family.");
    }
    if page.models.iter().any(|row| row.fields.pinnable) {
        text.push_str(" Pin one with work(action=\"run\", model=\"provider/model:variant\", …).");
    }

    let mut rows = Vec::with_capacity(count);
    for mut row in page.models {
        let fields = row.fields;
        let pin = format!("{}/{}", fields.provider, fields.model);
        text.push('\n');
        text.push_str(&pin);
        if let Some(cause) = fields.cause {
            if let Some(wire) = row.wire.as_object_mut() {
                wire.remove("pin");
            }
            text.push_str(" · can't be pinned: ");
            text.push_str(cause.sentence());
        } else {
            row.wire["pin"] = json!(pin);
            if !fields.variants.is_empty() {
                let variants = fields
                    .variants
                    .into_iter()
                    .map(|variant| {
                        if fields.default_variant.as_deref() == Some(variant.as_str()) {
                            format!("{variant} (default)")
                        } else {
                            variant
                        }
                    })
                    .collect::<Vec<_>>();
                text.push_str(&format!(" · {}", variants.join(", ")));
            }
            if !fields.service_tiers.is_empty() {
                text.push_str(&format!(" · {}", fields.service_tiers.join(", ")));
            }
            match fields.billing.as_deref() {
                Some("subscription") => text.push_str(" · plan"),
                Some("per_token") => text.push_str(" · pay per use"),
                _ => {}
            }
        }
        rows.push(row.wire);
    }

    let mut data = json!({
        "catalog_version": page.catalog_version,
        "consumer": page.consumer,
        "models": rows,
    });
    if let Some(cursor) = page.next_cursor {
        let mut next = json!({"cursor": cursor});
        if let Some(query) = query {
            next["query"] = json!(query);
        }
        text.push_str(&format!("\nNext page: available_models({next})."));
        data["next_cursor"] = json!(cursor);
    }
    ProgramReply::structured(text, data)
}
