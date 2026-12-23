use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use super::*;

pub type CatalogHireSelections = BTreeMap<String, Vec<String>>;

#[derive(Deserialize)]
struct Picks {
    sections: Vec<Section>,
}

#[derive(Deserialize)]
struct Section {
    key: String,
    min: usize,
    max: usize,
    options: Vec<OptionId>,
}

#[derive(Deserialize)]
struct OptionId {
    id: String,
}

pub fn validate_catalog_hire_selections(
    picks: Option<&serde_json::Value>,
    selections: Option<&CatalogHireSelections>,
) -> Result<(), &'static str> {
    const INVALID_PICKS: &str = "hire_catalog_invalid_picks";
    let sections = picks
        .map(|value| serde_json::from_value::<Picks>(value.clone()))
        .transpose()
        .map_err(|_| INVALID_PICKS)?
        .map_or_else(Vec::new, |picks| picks.sections);
    let mut keys = BTreeSet::new();
    for section in &sections {
        let options: BTreeSet<_> = section.options.iter().map(|o| o.id.as_str()).collect();
        if section.key.is_empty()
            || !keys.insert(section.key.as_str())
            || section.min > section.max
            || options.contains("")
            || options.len() != section.options.len()
        {
            return Err(INVALID_PICKS);
        }
        let chosen = selections
            .and_then(|selections| selections.get(&section.key))
            .map_or(&[][..], Vec::as_slice);
        if chosen.len() < section.min {
            return Err("hire_catalog_pick_required");
        }
        let unique: BTreeSet<_> = chosen.iter().map(String::as_str).collect();
        if chosen.len() > section.max || unique.len() != chosen.len() || !unique.is_subset(&options)
        {
            return Err("hire_catalog_pick_invalid");
        }
    }
    if selections
        .is_some_and(|selections| selections.keys().any(|key| !keys.contains(key.as_str())))
    {
        return Err("hire_catalog_pick_invalid");
    }
    Ok(())
}

fn selection_refusal(code: &'static str) -> rusqlite::Error {
    let message = match code {
        "hire_catalog_pick_required" => {
            "Choose the required install options before you approve this hire."
        }
        "hire_catalog_pick_invalid" => "Those choices don't match the options on this hire card.",
        "hire_catalog_invalid_picks" => {
            "The install choices couldn't be read; the hire is still open."
        }
        _ => "Install choices go only with Approve on a catalog persona hire.",
    };
    refuse(AskRefusal::new(code, message))
}

pub(in crate::ask) struct CatalogAnswer {
    frozen: FrozenAction,
    previous: Option<serde_json::Value>,
    selections: Option<CatalogHireSelections>,
}

impl CatalogAnswer {
    pub(in crate::ask) fn write(self, conn: &Connection, id: &str) -> rusqlite::Result<()> {
        let mut frozen = self.frozen;
        if let HireDecisionAction::Hire { params } = &mut frozen.action {
            if let Some(selections) = self.selections {
                params["catalog_review"]["selections"] =
                    serde_json::to_value(selections).map_err(json_err)?;
            }
        }
        conn.execute(
            "UPDATE hire_decisions SET action_json=?2 WHERE ask_id=?1 AND decision IS NULL",
            params![id, serde_json::to_string(&frozen).map_err(json_err)?],
        )?;
        Ok(())
    }
}

pub(in crate::ask) fn catalog_answer_matches(answer: Option<&CatalogAnswer>) -> bool {
    answer.is_none_or(|answer| {
        answer.previous
            == answer
                .selections
                .as_ref()
                .map(|value| serde_json::json!(value))
    })
}

pub(in crate::ask) fn catalog_answer_conn(
    conn: &Connection,
    ask: &AskRequest,
    answer: &str,
    selections: Option<&serde_json::Value>,
) -> rusqlite::Result<Option<CatalogAnswer>> {
    let wrong_answer = || selection_refusal("hire_catalog_selections_not_allowed");
    if ask.purpose != AskPurpose::HireDecision || answer != "Approve" {
        return if selections.is_some() {
            Err(wrong_answer())
        } else {
            Ok(None)
        };
    }
    let raw: String = conn.query_row(
        "SELECT action_json FROM hire_decisions WHERE ask_id=?1",
        [&ask.request_id],
        |row| row.get(0),
    )?;
    let frozen: FrozenAction = serde_json::from_str(&raw).map_err(json_err)?;
    let review = match &frozen.action {
        HireDecisionAction::Hire { params } => params.get("catalog_review"),
        _ => None,
    };
    let Some(review) = review else {
        return if selections.is_some() {
            Err(wrong_answer())
        } else {
            Ok(None)
        };
    };
    let selections = selections
        .map(|value| serde_json::from_value::<CatalogHireSelections>(value.clone()))
        .transpose()
        .map_err(|_| selection_refusal("hire_catalog_pick_invalid"))?;
    validate_catalog_hire_selections(review.get("picks"), selections.as_ref())
        .map_err(selection_refusal)?;
    Ok(Some(CatalogAnswer {
        previous: review.get("selections").cloned(),
        frozen,
        selections,
    }))
}
