use std::{collections::BTreeSet, sync::LazyLock};

use prefrontal_base::llm_runner_consumer::service_items::capacity_from_route_key;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::consult::{plan_view::seated_policy_width, ConsultSnapshot};
use regex::Regex;

use crate::{
    campaign::{CampaignPorts, CampaignService},
    consult::runtime::executed_plan,
};

pub(super) fn parse(suffix: &str) -> Option<(Vec<&str>, &str)> {
    static CLAUSE_END: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[;\r\n]|[.!?](?:\s|$)").unwrap());
    static SEPARATOR: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i),[ \t]*(?:and[ \t]+)?|[ \t]+and[ \t]+").unwrap());
    let suffix = suffix.trim_start_matches(|c: char| c.is_whitespace() || ":.-`".contains(c));
    let (roster, guidance) = CLAUSE_END.find(suffix).map_or((suffix, ""), |end| {
        (&suffix[..end.start()], suffix[end.end()..].trim_start())
    });
    let names = SEPARATOR.split(roster).map(str::trim).collect::<Vec<_>>();
    names
        .iter()
        .all(|name| !name.is_empty())
        .then_some((names, guidance))
}

fn names_model(name: &str, model: &str) -> bool {
    model.eq_ignore_ascii_case(name)
        || model
            .split_once('/')
            .is_some_and(|(_, id)| id.eq_ignore_ascii_case(name))
}

impl CampaignService {
    pub(super) fn require_current_refire_wall(
        &self,
        ports: &dyn CampaignPorts,
        source_id: &str,
        ask_id: &str,
    ) -> Result<(), ManagerOpError> {
        if ports
            .store()
            .spec_refire_wall_is_current(source_id, ask_id)
            .map_err(ManagerOpError::store)?
        {
            Ok(())
        } else {
            Err(ManagerOpError::invalid(
                "This wall question is no longer current: the campaign moved on, or another answer was already applied. Read the campaign with work(action=\"show\") and answer its current question.",
            ))
        }
    }

    pub(super) async fn preflight_wall_roster(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        roster: &[&str],
    ) -> Result<Vec<String>, ManagerOpError> {
        let routing = &self.ctx.route_cooldown_recorder;
        let catalog = routing
            .catalog_model_keys()
            .await
            .map_err(ManagerOpError::executor)?;
        let unknown = roster
            .iter()
            .copied()
            .filter(|name| !catalog.iter().any(|key| names_model(name, key)))
            .collect::<Vec<_>>();
        if !unknown.is_empty() {
            return Err(ManagerOpError::invalid(format!(
                "These names match no model in routing's catalog: {}. Name each model as provider/model (for example anthropic/claude-opus-5-5) and send the roster again. Nothing was retired.",
                unknown.join(", ")
            )));
        }
        let excluded = catalog
            .into_iter()
            .filter(|key| !roster.iter().any(|name| names_model(name, key)))
            .collect::<Vec<_>>();
        let (mut input, requested) =
            self.round_zero_select_input(snapshot, &executed_plan(snapshot)?)?;
        // A new wall answer replaces an earlier owner roster, not the caller's exclusions.
        input.exclude_route_keys = serde_json::from_str(&snapshot.consult.exclude_route_keys_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        input.exclude_route_keys.extend(excluded.iter().cloned());
        input.package_tokens = Some(self.consult_seating_package_tokens(ports, snapshot).await?);
        let selection = routing.estimate_panel(input).await.map_err(|error| {
            ManagerOpError::executor(format!("Routing could not check the roster {}: {error}. Nothing was retired; send the roster again or choose another answer.", roster.join(", ")))
        })?;
        let width = selection
            .policy
            .as_ref()
            .map(seated_policy_width)
            .transpose()
            .map_err(ManagerOpError::corrupt)?
            .flatten()
            .unwrap_or(requested);
        let seated = selection
            .members
            .iter()
            .filter_map(|member| capacity_from_route_key(&member.route_key))
            .collect::<BTreeSet<_>>();
        let outside_roster = seated
            .iter()
            .any(|key| !roster.iter().any(|name| names_model(name, key)));
        if selection.members.len() < width.min(2) || outside_roster {
            let refused = roster
                .iter()
                .copied()
                .filter(|name| !seated.iter().any(|key| names_model(name, key)))
                .collect::<Vec<_>>();
            let names = if refused.is_empty() { roster } else { &refused };
            let reason = selection.shortfall.map_or_else(
                || "panel_shortfall".to_string(),
                |shortfall| shortfall.to_string(),
            );
            return Err(ManagerOpError::invalid(format!(
                "Routing cannot seat enough panel members from {}: {reason}. Nothing was retired; name more models, or choose to wait.",
                names.join(", ")
            )));
        }
        Ok(excluded)
    }
}
