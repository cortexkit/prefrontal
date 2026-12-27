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

fn unavailable() -> HandlerOutcome {
    refused(
        prefrontal_core_module::agent_configuration::knowhow_refusal("skill_source_unavailable"),
    )
}

pub(super) fn publish(
    resolved: Option<&KnowhowInventory>,
    state: &CoreState,
    outcome: HandlerOutcome,
) -> HandlerOutcome {
    if !matches!(outcome, HandlerOutcome::Streamed) {
        if let Some(Err(error)) = resolved.map(|resolved| resolved.ensure_current(&state.manager)) {
            return refused(error);
        }
    }
    outcome
}

pub(super) async fn get(
    id: &str,
    params: &Value,
    root: Option<&Path>,
    resolved: Option<&KnowhowInventory>,
    installed: &InstalledPackages,
    state: &CoreState,
    catalog: Option<&CatalogConsumer>,
) -> Option<HandlerOutcome> {
    if id.is_empty() {
        return Some(failure("knowhow.get requires a non-empty string id"));
    }
    let reserved = is_row_id_key(id) || is_plugin_guide_key(id);
    let Some(resolved) = resolved else {
        return reserved.then(|| unavailable());
    };
    let row = match resolved.inventory().lookup(id) {
        Lookup::Visible(row) => row,
        Lookup::Off => {
            return Some(refused(
                prefrontal_core_module::agent_configuration::knowhow_refusal("skill_not_available"),
            ));
        }
        Lookup::SourceUnavailable => {
            // Scoped package ids are reserved even when they have no local
            // owner. If a matching package is installed locally, skip the cached Catalog listing.
            if id.starts_with('@')
                && id.contains('/')
                && !installed.pins().any(|pin| pin.name == id)
            {
                if let Some(text) = online_fetch(catalog, id) {
                    return Some(skill_text(text));
                }
            }
            return Some(unavailable());
        }
        Lookup::NotFound if reserved => {
            let guide = resolved
                .catalog_guides(&state.manager, Some(id))
                .await
                .pop();
            return Some(guide.map_or_else(unavailable, |guide| skill_text(guide.body)));
        }
        Lookup::NotFound => return None,
    };
    Some(match row.location.as_ref() {
        Some(Location::File { .. }) => match knowhow::read_resolved_file(row) {
            Some(text) if knowhow::placed_package(row).is_some() => {
                let notices =
                    CatalogConsumer::installed_skill_notices(installed, &packages(resolved));
                skill_text(format!("{notices}{text}"))
            }
            Some(text) => skill_text(text),
            None => unavailable(),
        },
        Some(Location::Package(member)) => {
            let Some(catalog) = &state.catalog else {
                return Some(unavailable());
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
                Ok(Some((text, _))) => skill_text(text),
                Ok(None) => unavailable(),
                Err(refusal) => catalog_refusal(refusal),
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
            Ok(text) => skill_text(text),
            Err(error) => refused(error),
        },
        None => unavailable(),
    })
}
