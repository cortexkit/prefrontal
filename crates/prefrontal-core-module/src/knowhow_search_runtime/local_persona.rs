use super::*;

pub(super) fn prepend(local: &str, text: String) -> String {
    match (local.is_empty(), text.is_empty()) {
        (true, _) => text,
        (false, true) => local.to_owned(),
        (false, false) => format!("{local}\n{text}"),
    }
}

pub(crate) fn search(
    store: &AlfonsoCoreStore,
    agent: Option<&str>,
    params: &Value,
) -> Result<String, ErrorBody> {
    let (Some(agent), Ok(request)) = (agent, knowhow::SearchRequest::parse(params)) else {
        return Ok(String::new());
    };
    let Some(agent) = store.get_agent_row(agent).map_err(failed)? else {
        return Ok(String::new());
    };
    if store
        .agent_placement_workspace(&agent)
        .map_err(failed)?
        .is_none()
    {
        return Ok(String::new());
    }
    let rows = store.private_personas().map_err(failed)?;
    Ok(render(rows, &request.query))
}

fn failed(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "could not search local persona summaries");
    ErrorBody::new(
        "knowhow_failed",
        "could not read local persona summaries; knowhow lists other results without them",
    )
}

fn render(rows: Vec<prefrontal_core_store::local_persona::LocalPersonaRow>, query: &str) -> String {
    let query = query.to_lowercase();
    rows.into_iter()
        .filter_map(|row| {
            let package = row.bytes.checked_package()?;
            let summary = package
                .summary
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            let searchable = format!("persona {} {}", row.name, summary.to_lowercase());
            query
                .split_whitespace()
                .all(|word| searchable.contains(word))
                .then(|| {
                    format!(
                        "id={} kind=persona version={} publisher=local\t{}",
                        row.name, row.bytes.digest, summary
                    )
                })
        })
        .collect::<Vec<_>>()
        .join("\n")
}
