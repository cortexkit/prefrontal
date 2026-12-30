//! What a round's candidate slice plan keeps of the plan before it.
//!
//! Each merge writes the whole plan anew. Unless it sees its previous plan, it words every
//! acceptance criterion differently, and one that is gone can't be told from one that was reworded.

use prefrontal_core::campaign::spec::SpecSlicePlan;
use prefrontal_core::campaign::SpecRoundRecord;
use serde_json::Value;

fn round_plan(round: &SpecRoundRecord) -> Option<SpecSlicePlan> {
    let validation = serde_json::from_str::<Value>(&round.validation_json).ok()?;
    serde_json::from_value(validation.get("slice_plan")?.clone()).ok()
}

/// The merge's own last plan, whether it validated or not, and how to treat it.
pub fn previous_slice_plan_prompt(previous_round: Option<&SpecRoundRecord>) -> String {
    let Some(plan) = previous_round
        .and_then(round_plan)
        .and_then(|plan| serde_json::to_string(&plan).ok())
    else {
        return String::new();
    };
    format!(
        "\n\nPREVIOUS CANDIDATE SLICE PLAN\nThis is the slice_plan you returned in the last round. Build this round's plan from it. Copy every acceptance criterion that still holds word for word, even when you move it to another slice. Change, merge or drop one only when a finding, a ruling, a changed section or the criteria cap requires it, and name each dropped one with its reason in the read of convergence_assessment. The owner is shown every criterion that isn't in the new plan word for word.\n{plan}"
    )
}

/// The criteria of the last round's plan that `plan` doesn't have word for word, with the slice
/// that had them, and how many there were. `None` when there is no earlier plan to compare with.
pub(super) fn criteria_not_carried(
    rounds: &[SpecRoundRecord],
    round: i64,
    plan: &SpecSlicePlan,
) -> Option<(Vec<(String, String)>, usize)> {
    let words = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    let previous = rounds
        .iter()
        .filter(|record| record.round < round)
        .max_by_key(|record| record.round)
        .and_then(round_plan)?;
    let kept = plan
        .slices
        .iter()
        .flat_map(|slice| &slice.acceptance_criteria)
        .map(|criterion| words(criterion))
        .collect::<std::collections::BTreeSet<_>>();
    let before = previous
        .slices
        .iter()
        .flat_map(|slice| {
            slice
                .acceptance_criteria
                .iter()
                .map(|criterion| (slice.id.clone(), words(criterion)))
        })
        .collect::<Vec<_>>();
    let total = before.len();
    let missing = before
        .into_iter()
        .filter(|(_, criterion)| !kept.contains(criterion))
        .collect();
    Some((missing, total))
}

/// The part of the owner's report that lists them, or nothing.
pub(super) fn render_criteria_not_carried(
    rounds: &[SpecRoundRecord],
    round: i64,
    plan: Option<&SpecSlicePlan>,
) -> String {
    let Some((missing, total)) = plan.and_then(|plan| criteria_not_carried(rounds, round, plan))
    else {
        return String::new();
    };
    if missing.is_empty() {
        return String::new();
    }
    let list = missing
        .iter()
        .map(|(slice, criterion)| format!("- `{slice}`: {criterion}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "## Acceptance criteria that changed since the last plan\n\n{} of the last plan's {total} criteria aren't in this plan word for word. Some are only reworded or merged, others can be gone. Compare them with the plan below. To bring one back, answer with guidance that quotes it.\n\n{list}\n\n",
        missing.len()
    )
}

/// The sentence in the question to the owner, or nothing.
pub(super) fn criteria_not_carried_note(
    rounds: &[SpecRoundRecord],
    round: i64,
    plan: Option<&SpecSlicePlan>,
) -> Option<String> {
    let (missing, total) = criteria_not_carried(rounds, round, plan?)?;
    (!missing.is_empty()).then(|| {
        format!(
            "{} of the last plan's {total} acceptance criteria aren't in this plan word for word. The report lists them, because one of them can be lost and not only reworded.",
            missing.len()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn plan(criteria: &[&str]) -> Value {
        json!({"schema":1, "slices":[{"id":"store", "acceptance_criteria":criteria,
            "dependencies":[], "file_fence":["src/store.rs"]}]})
    }

    fn record(round: i64, criteria: &[&str]) -> SpecRoundRecord {
        SpecRoundRecord {
            round,
            validation_json: json!({"valid":true, "slice_plan":plan(criteria)}).to_string(),
            campaign_id: "ct_carry".into(),
            finding_counts_json: "{}".into(),
            findings_json: "[]".into(),
            accepted_sections_json: "{}".into(),
            aggregator_json: "{}".into(),
            created_at: 0,
        }
    }

    #[test]
    fn a_lost_criterion_reaches_the_owner_and_the_next_merge_sees_its_plan() {
        let rounds = [
            record(3, &["Old."]),
            record(4, &["A failed read is reported.", "Two  stores agree."]),
            record(5, &["Two stores agree.", "New."]),
        ];
        let now = serde_json::from_value(plan(&["Two stores agree.", "New."])).unwrap();
        let report = render_criteria_not_carried(&rounds, 5, Some(&now));
        assert!(
            report.contains("1 of the last plan's 2 criteria"),
            "{report}"
        );
        assert!(report.contains("- `store`: A failed read is reported."));
        assert!(!report.contains("Two stores agree."));
        assert!(criteria_not_carried_note(&rounds, 5, Some(&now)).is_some());

        let prompt = previous_slice_plan_prompt(Some(&rounds[1]));
        assert!(prompt.contains("A failed read is reported."));
        assert!(previous_slice_plan_prompt(None).is_empty());
        let same =
            serde_json::from_value(plan(&["A failed read is reported.", "Two stores agree."]));
        assert!(render_criteria_not_carried(&rounds, 5, Some(&same.unwrap())).is_empty());
        assert!(criteria_not_carried_note(&rounds, 5, None).is_none());
    }
}
