use super::*;
use prefrontal_base::{
    catalog_install::InstalledPackages,
    skill_inventory::{is_plugin_guide_key, is_row_id_key, Lookup},
};
use std::collections::BTreeSet;

/// The packages whose notices belong in a reply, wherever their text is read.
fn packages(resolved: &KnowhowInventory) -> BTreeSet<String> {
    resolved
        .inventory()
        .rows()
        .filter(|row| row.visible())
        .filter_map(|row| match &row.location {
            Some(Location::Package(member)) => Some(member.package.as_str()),
            _ => knowhow::placed_package(row),
        })
        .map(str::to_owned)
        .collect()
}

fn unavailable(surface: Surface) -> HandlerOutcome {
    surface.refused(
        prefrontal_core_module::agent_configuration::knowhow_refusal("skill_source_unavailable"),
    )
}

pub(super) fn publish(
    surface: Surface,
    resolved: Option<&KnowhowInventory>,
    state: &CoreState,
    outcome: HandlerOutcome,
) -> HandlerOutcome {
    if !matches!(outcome, HandlerOutcome::Streamed) {
        if let Some(Err(error)) = resolved.map(|resolved| resolved.ensure_current(&state.manager)) {
            return surface.refused(error);
        }
    }
    outcome
}

pub(super) async fn get(
    surface: Surface,
    id: &str,
    params: &Value,
    root: Option<&Path>,
    resolved: Option<&KnowhowInventory>,
    installed: &InstalledPackages,
    state: &CoreState,
) -> Option<HandlerOutcome> {
    if id.is_empty() {
        return Some(surface.failure("knowhow.get requires a non-empty string id".into()));
    }
    let reserved = is_row_id_key(id) || is_plugin_guide_key(id);
    let Some(resolved) = resolved else {
        return reserved.then(|| unavailable(surface));
    };
    let row = match resolved.inventory().lookup(id) {
        Lookup::Visible(row) => row,
        Lookup::Off => {
            return Some(surface.refused(
                prefrontal_core_module::agent_configuration::knowhow_refusal("skill_not_available"),
            ));
        }
        Lookup::SourceUnavailable => return Some(unavailable(surface)),
        Lookup::NotFound => return reserved.then(|| unavailable(surface)),
    };
    Some(match row.location.as_ref() {
        Some(Location::File { .. }) => match knowhow::read_resolved_file(row) {
            Some(text) if knowhow::placed_package(row).is_some() => {
                let notices =
                    CatalogConsumer::installed_skill_notices(installed, &packages(resolved));
                surface.text("get", format!("{notices}{text}"), params)
            }
            Some(text) => surface.text("get", text, params),
            None => unavailable(surface),
        },
        Some(Location::Package(member)) => {
            let Some(catalog) = &state.catalog else {
                return Some(unavailable(surface));
            };
            match catalog
                .installed_knowhow(
                    installed,
                    &packages(resolved),
                    "get",
                    &json!({"id": member.package}),
                )
                .await
            {
                Ok(Some((text, _))) => surface.text("get", text, params),
                Ok(None) => unavailable(surface),
                Err(refusal) => surface.catalog_refusal(refusal),
            }
        }
        Some(Location::Plugin { .. }) => match resolved
            .read_plugin(
                &state.manager,
                installed,
                root,
                row.view.id.as_str(),
                params["path"].as_str(),
            )
            .await
        {
            Ok(text) => surface.text("get", text, params),
            Err(error) => surface.refused(error),
        },
        None => unavailable(surface),
    })
}
