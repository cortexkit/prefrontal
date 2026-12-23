use prefrontal_base::fetch_plan::head_selection::HeadSelection;
use prefrontal_base::persona::manifest::PersonaNeed;
use prefrontal_base::skill_inventory::{
    Delivery, Inventory, LegacyKey, Location, ReasonCode, SkillRow, Source, SourceKind, PIN_LIMIT,
};
use serde_json::{json, Value};

pub(in crate::agent_configuration) fn inventory(
    skills: &Inventory,
    applied: Option<&HeadSelection>,
    has_running_plan: bool,
    persona_applied: bool,
) -> Value {
    let mut rows = skills
        .rows()
        .map(|row| {
            let mut item = json!(row.view);
            item["source"]["label"] = json!(source_label(&row.view.source));
            if let Some(reason) = row.view.reason_code {
                item["reason"] = json!(row_reason(reason));
            }
            item["pinState"] = json!(pin_state(
                skills,
                row,
                applied,
                has_running_plan,
                persona_applied
            ));
            item
        })
        .collect::<Vec<_>>();
    sort_rows(&mut rows);
    let unavailable = skills
        .unavailable_sources
        .iter()
        .map(|source| {
            let mut row = json!(source);
            row["reason"] = json!(source_reason(source.kind));
            row
        })
        .collect::<Vec<_>>();
    json!({"revision": skills.revision, "items": rows, "unavailableSources": unavailable})
}

fn sort_rows(rows: &mut [Value]) {
    rows.sort_by_cached_key(|row| {
        (
            row["title"].as_str().unwrap_or_default().to_lowercase(),
            row["id"].as_str().unwrap_or_default().to_owned(),
        )
    });
}

fn publisher_name(publisher: &str) -> &str {
    let publisher = publisher.trim_start_matches('@');
    if publisher.eq_ignore_ascii_case("cortexkit") {
        "CortexKit"
    } else {
        publisher
    }
}

fn source_label(source: &Source) -> String {
    match source {
        Source::Project { .. } => "This project".into(),
        Source::Shared {
            reference: None, ..
        } => "Shared folder".into(),
        Source::Shared {
            reference: Some(reference),
            publisher,
            relative_folder,
        } => {
            let owner = reference
                .as_str()
                .strip_prefix("github:")
                .and_then(|reference| reference.split_once('/'))
                .map(|(owner, _)| owner);
            let publisher = publisher
                .as_deref()
                .or(owner)
                .map(publisher_name)
                .unwrap_or_default();
            let target = if relative_folder.is_some() {
                "Shared folder"
            } else {
                "GitHub"
            };
            format!("{publisher} · {target}")
        }
        Source::Package { publisher, .. } => publisher.as_deref().map_or_else(
            || "Package".into(),
            |publisher| format!("{} · Package", publisher_name(publisher)),
        ),
        Source::PluginPackage { plugin_title, .. } => format!("{plugin_title} · Plugin package"),
    }
}

fn row_reason(reason: ReasonCode) -> String {
    match reason {
        ReasonCode::PersonaRequired => {
            "This Fonso's persona requires this skill, so it stays pinned.".into()
        }
        ReasonCode::ConflictingChoices => {
            "Older saved choices for this skill disagree. Choose again to settle it.".into()
        }
        ReasonCode::PinLimit => format!(
            "This Fonso already has {PIN_LIMIT} pinned skills, so this one stays in search."
        ),
        ReasonCode::NotInstalled => "This skill isn't installed on this computer.".into(),
        ReasonCode::SourceUnavailable => {
            "This skill isn't available on this computer right now, so its choice can't be changed."
                .into()
        }
    }
}

fn source_reason(kind: SourceKind) -> &'static str {
    match kind {
        SourceKind::Project => {
            "The project's skills folder couldn't be read, so some skills may be missing."
        }
        SourceKind::Shared => {
            "The shared skills folder couldn't be read, so some skills may be missing."
        }
        SourceKind::Package => {
            "Installed skill packages couldn't be read, so some skills may be missing."
        }
        SourceKind::PluginPackage => {
            "Some plugin skills couldn't be loaded from Service Connections, so they may be missing."
        }
    }
}

fn pin_state(
    skills: &Inventory,
    row: &SkillRow,
    applied: Option<&HeadSelection>,
    has_running_plan: bool,
    persona_applied: bool,
) -> &'static str {
    if row.mandatory() && !row.explicit_in_persona && row.view.effective == Some(Delivery::Pinned) {
        return if persona_applied {
            "present"
        } else {
            "unknown"
        };
    }
    if !has_running_plan || row.location.is_none() {
        return "unknown";
    }
    let present = applied.is_some_and(|applied| {
        let pins = if row.guide_key.is_some() {
            &applied.pinned_plugins
        } else {
            &applied.pinned_skills
        };
        pins.keys().any(|key| {
            skills
                .alias_owner(key)
                .is_some_and(|owner| owner.view.id == row.view.id)
        })
    });
    match (row.pin_in_prompt(), present) {
        (false, false) => "absent",
        (false, true) => "pending_remove",
        (true, false) => "pending_add",
        (true, true) => "present",
    }
}

pub(in crate::agent_configuration) fn legacy(reply: &mut Value, skills: &Inventory) {
    let mut persona = Vec::new();
    let mut other = Vec::new();
    for row in skills.rows() {
        // The plugin access list remains a separate legacy control, and has
        // a delivery only for an available matched guide.
        if matches!(row.location, Some(Location::Plugin { .. })) {
            continue;
        }
        let view = &row.view;
        let id = row
            .catalog_package
            .as_deref()
            .or_else(|| match &view.source {
                Source::Shared {
                    reference: Some(reference),
                    ..
                } => Some(reference.as_str()),
                _ => None,
            })
            .unwrap_or_else(|| skills.reference_for(row));
        let mut legacy = json!({
            "id": id,
            "title": view.title,
            "need": view.persona_need.unwrap_or(PersonaNeed::Optional),
            "locked": row.mandatory(),
            "checked": row.visible(),
            "delivery": view.effective,
            "deliveries": view.allowed,
        });
        match view.reason_code {
            Some(ReasonCode::PinLimit) => legacy["over_limit"] = json!(true),
            Some(ReasonCode::NotInstalled) => legacy["not_installed"] = json!(true),
            _ => {}
        }
        if view.persona_need.is_some() || row.location.is_none() {
            &mut persona
        } else {
            &mut other
        }
        .push(legacy);
    }
    sort_rows(&mut persona);
    sort_rows(&mut other);
    reply["skills"] = json!(persona);
    reply["other"]["skills"] = json!(other);
}

pub(in crate::agent_configuration) fn guide_delivery(
    skills: &Inventory,
    package: &str,
) -> Option<Delivery> {
    skills
        .verified_legacy_row(&LegacyKey::PluginGuide(package.to_owned()))?
        .view
        .effective
}
