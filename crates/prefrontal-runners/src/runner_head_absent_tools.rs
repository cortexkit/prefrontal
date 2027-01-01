//! Tools that the runner had to leave out of a chat.
//!
//! A runner fetches the definitions of an optional tool item itself. If the provider doesn't
//! answer in that moment, the chat goes on without the tool and the runner lists the item in
//! `absent_items`. The plan still names it, so comparing plans never shows that something is
//! missing, and the runner asks again only when a new refresh names the provider.

use super::*;
use crate::fetch_plan::plan::FetchPlan;
use crate::fetch_plan::provider::ProviderObservation;

/// The provider can answer this program and still fail for the runner. Without a pause, such a
/// chat would get a new generation with every pass. A refused refresh changed nothing, so the
/// next pass may ask again.
const ASK_AGAIN_MS: i64 = 60 * 60 * 1000;

/// The providers whose tools the chat lacks, although its plan names them and they answer now.
pub(super) fn answering_again(
    pass: &Pass<'_>,
    composition: &FetchPlan,
    plan: &Value,
    now: i64,
) -> Vec<String> {
    let Some(baseline) = &pass.head.details.baseline else {
        return Vec::new();
    };
    // A pending change may bring the tools. Its result shows in the next baseline.
    if baseline.pending.is_some() {
        return Vec::new();
    }
    let asked_lately = |provider: &str| {
        pass.row.as_ref().is_some_and(|row| {
            row.outcome == Some(Outcome::Accepted)
                && row
                    .requested_at_ms
                    .is_some_and(|at| now.saturating_sub(at) < ASK_AGAIN_MS)
                && row
                    .request
                    .as_ref()
                    .and_then(|request| request.refetch.as_ref())
                    .is_some_and(|asked| asked.iter().any(|asked| asked == provider))
        })
    };
    // `effective` describes the plan in force; the members beside it can be older.
    let absent = match baseline.extensions.get("effective") {
        Some(effective) => effective.get("absent_items"),
        None => baseline.extensions.get("absent_items"),
    };
    let providers: BTreeSet<&str> = absent
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item["kind"] == "tool")
        .filter_map(|item| item["provider"].as_str())
        .collect();
    providers
        .into_iter()
        .filter(|provider| {
            composition.provider_observations.get(*provider)
                == Some(&ProviderObservation::Available)
                && tool_refetch::plan_item(plan, provider).is_some()
                && !asked_lately(provider)
        })
        .map(str::to_owned)
        .collect()
}
