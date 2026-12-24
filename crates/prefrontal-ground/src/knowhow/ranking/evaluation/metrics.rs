use std::{collections::BTreeMap, fmt::Write as _};

use super::MAX_RESULTS;

/// Rank used for movement math when the expected skill misses the top eight.
/// A miss sits just outside the scored window, so moving from a miss to rank
/// 2 counts as moving up by seven.
const MISS_RANK: usize = MAX_RESULTS + 1;

#[derive(Default)]
pub(super) struct Metrics {
    answered: usize,
    reciprocal_ranks: f64,
    first_hits: usize,
    top_three_hits: usize,
    no_answer: usize,
    false_positives: usize,
}

impl Metrics {
    pub(super) fn observe<'a>(
        &mut self,
        expected: &[String],
        ids: impl Iterator<Item = &'a str>,
    ) -> Option<usize> {
        if expected.is_empty() {
            self.no_answer += 1;
            self.false_positives += usize::from(ids.take(MAX_RESULTS).next().is_some());
            return None;
        }
        self.answered += 1;
        if let Some(index) = ids
            .take(MAX_RESULTS)
            .position(|id| expected.iter().any(|e| e == id))
        {
            self.reciprocal_ranks += 1.0 / (index + 1) as f64;
            self.first_hits += usize::from(index == 0);
            self.top_three_hits += usize::from(index < 3);
            return Some(index + 1);
        }
        None
    }

    fn means(&self) -> Option<(f64, f64, f64)> {
        (self.answered > 0).then(|| {
            let count = self.answered as f64;
            (
                self.reciprocal_ranks / count,
                self.first_hits as f64 / count,
                self.top_three_hits as f64 / count,
            )
        })
    }

    fn write_row(&self, report: &mut String, ranking: &str) {
        let means = self.means().map_or_else(
            || "— | — | —".to_owned(),
            |(mrr, hit1, hit3)| format!("{mrr:.6} | {hit1:.6} | {hit3:.6}"),
        );
        writeln!(
            report,
            "| {ranking} | {means} | {} / {} |",
            self.false_positives, self.no_answer
        )
        .unwrap();
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct TopScores {
    pub(super) fused: Option<f64>,
    pub(super) reranked: Option<f64>,
}

#[derive(Default)]
struct SkillBreakdown {
    words: Metrics,
    fused: Metrics,
    reranked: Metrics,
}

/// Rank changes for answerable queries, comparing fused and reranked order.
/// The change is fused rank minus reranked rank, so a positive change moved
/// the expected skill up. Misses use MISS_RANK, so a miss to a hit counts as
/// moving up and a hit to a miss counts as moving down.
#[derive(Default)]
struct RerankMovement {
    up: Vec<i32>,
    same: Vec<i32>,
    down: Vec<i32>,
}

impl RerankMovement {
    fn observe(&mut self, fused: Option<usize>, reranked: Option<usize>) {
        let fused = fused.unwrap_or(MISS_RANK) as i32;
        let reranked = reranked.unwrap_or(MISS_RANK) as i32;
        let change = fused - reranked;
        if change > 0 {
            self.up.push(change);
        } else if change < 0 {
            self.down.push(change);
        } else {
            self.same.push(0);
        }
    }
}

#[derive(Default)]
pub(super) struct Summary {
    pub(super) words: Metrics,
    pub(super) fused: Metrics,
    pub(super) reranked: Metrics,
    pub(super) missing_skill: usize,
    pub(super) unresolved_scope: usize,
    pub(super) installed_catalog: usize,
    pub(super) reached_fusion: usize,
    eligible_rerank: usize,
    reached_rerank: usize,
    rerank_failures: BTreeMap<String, usize>,
    answered_scores: Vec<TopScores>,
    no_answer_scores: Vec<(usize, TopScores)>,
    per_skill: BTreeMap<String, SkillBreakdown>,
    movement: RerankMovement,
}

impl Summary {
    /// Record one answerable or no-answer query across all three rankings.
    /// Per-skill rows count the query once per expected skill id, using that
    /// id alone, so a query with several expected ids contributes to each of
    /// their rows. Movement compares fused and reranked first-hit ranks for
    /// the whole expected set, matching the primary mean reciprocal rank (MRR).
    pub(super) fn observe_rankings(
        &mut self,
        expected: &[String],
        words: &[&str],
        fused: &[&str],
        reranked: &[&str],
    ) {
        let words_rank = self.words.observe(expected, words.iter().copied());
        let fused_rank = self.fused.observe(expected, fused.iter().copied());
        let reranked_rank = self.reranked.observe(expected, reranked.iter().copied());
        if expected.is_empty() {
            return;
        }
        for id in expected {
            let single = [id.clone()];
            let entry = self.per_skill.entry(id.clone()).or_default();
            entry.words.observe(&single, words.iter().copied());
            entry.fused.observe(&single, fused.iter().copied());
            entry.reranked.observe(&single, reranked.iter().copied());
        }
        let _ = words_rank;
        self.movement.observe(fused_rank, reranked_rank);
    }

    pub(super) fn observe_rerank(&mut self, result: Result<f32, String>) -> Option<f64> {
        self.eligible_rerank += 1;
        match result {
            Ok(score) => {
                self.reached_rerank += 1;
                Some(f64::from(score))
            }
            Err(cause) => {
                *self.rerank_failures.entry(cause).or_default() += 1;
                None
            }
        }
    }

    pub(super) fn record_scores(&mut self, no_answer_line: Option<usize>, scores: TopScores) {
        if let Some(line) = no_answer_line {
            self.no_answer_scores.push((line, scores));
        } else {
            self.answered_scores.push(scores);
        }
    }

    pub(super) fn write_section(&self, report: &mut String, title: &str) {
        writeln!(report, "\n## {title}\n\n| Ranking | MRR@8 (primary) | Hit@1 | Hit@3 | Wrong answers / no-answer queries |\n|---|---:|---:|---:|---:|").unwrap();
        self.words.write_row(report, "Words only");
        self.fused.write_row(report, "Fused");
        self.reranked.write_row(report, "Fused + Synapse rerank");
        write!(
            report,
            "\nScored: {} answerable and {} no-answer queries ({} reached fusion).\nRerank: {}/{} returned scores",
            self.words.answered, self.words.no_answer, self.reached_fusion, self.reached_rerank,
            self.eligible_rerank,
        ).unwrap();
        for (index, (cause, count)) in self.rerank_failures.iter().enumerate() {
            let separator = if index == 0 { ": " } else { ", " };
            write!(report, "{separator}{count} × {cause}").unwrap();
        }
        writeln!(report,
            ".\n\
             Dropped: {} with all expected skills absent; {} project unresolved; {} installed catalog.\n\n\
             | Top score | Answerable: median [min, max] (n) | No answer: median [min, max] (n) |\n\
             |---|---:|---:|",
             self.missing_skill, self.unresolved_scope, self.installed_catalog,
        ).unwrap();
        for (stage, get_score) in [
            (
                "Fused RRF",
                (|s: &TopScores| s.fused) as fn(&TopScores) -> Option<f64>,
            ),
            ("Synapse rerank", |s: &TopScores| s.reranked),
        ] {
            let answered = spread(self.answered_scores.iter().filter_map(get_score));
            let no_answer = spread(
                self.no_answer_scores
                    .iter()
                    .filter_map(|(_, s)| get_score(s)),
            );
            writeln!(report, "| {stage} | {answered} | {no_answer} |").unwrap();
        }
        self.write_per_skill(report);
        self.write_movement(report);
        if !self.no_answer_scores.is_empty() {
            writeln!(report, "\n| No-answer set line | Top fused RRF score | Top Synapse rerank score |\n|---:|---:|---:|").unwrap();
            let mut rows = self.no_answer_scores.iter().collect::<Vec<_>>();
            rows.sort_by_key(|(line, _)| *line);
            for (line, scores) in rows {
                let display = |score: Option<f64>| {
                    score.map_or_else(|| "—".to_owned(), |v| format!("{v:.6}"))
                };
                writeln!(
                    report,
                    "| {line} | {} | {} |",
                    display(scores.fused),
                    display(scores.reranked)
                )
                .unwrap();
            }
        }
    }

    /// One row per expected skill id, using only skill ids and counts.
    /// Recorded queries are private, so query text never reaches the report.
    fn write_per_skill(&self, report: &mut String) {
        writeln!(
            report,
            "\n### Per expected skill (answerable only)\n\n\
             | Expected skill | n | Words MRR@8 | Words Hit@1 | Fused MRR@8 | Fused Hit@1 | Rerank MRR@8 | Rerank Hit@1 |\n\
             |---|---:|---:|---:|---:|---:|---:|---:|"
        )
        .unwrap();
        for (skill, breakdown) in &self.per_skill {
            let (words_mrr, words_hit1) = mrr_and_hit1(&breakdown.words);
            let (fused_mrr, fused_hit1) = mrr_and_hit1(&breakdown.fused);
            let (reranked_mrr, reranked_hit1) = mrr_and_hit1(&breakdown.reranked);
            writeln!(
                report,
                "| {skill} | {} | {words_mrr} | {words_hit1} | {fused_mrr} | {fused_hit1} | {reranked_mrr} | {reranked_hit1} |",
                breakdown.words.answered,
            )
            .unwrap();
        }
    }

    /// Counts of answerable queries where rerank moved the expected skill up,
    /// down, or left it in place relative to fused, with the median change.
    fn write_movement(&self, report: &mut String) {
        writeln!(
            report,
            "\n### Rerank movement vs fused (answerable only)\n\n\
             | Rerank vs fused | n | Median rank change (fused \u{2212} reranked, miss = 9) |\n\
             |---|---:|---:|"
        )
        .unwrap();
        for (label, changes) in [
            ("Moved up", &self.movement.up),
            ("No change", &self.movement.same),
            ("Moved down", &self.movement.down),
        ] {
            writeln!(
                report,
                "| {label} | {} | {} |",
                changes.len(),
                format_median_change(changes),
            )
            .unwrap();
        }
    }
}

fn mrr_and_hit1(metrics: &Metrics) -> (String, String) {
    match metrics.means() {
        None => ("\u{2014}".to_owned(), "\u{2014}".to_owned()),
        Some((mrr, hit1, _)) => (format!("{mrr:.6}"), format!("{hit1:.6}")),
    }
}

fn format_median_change(changes: &[i32]) -> String {
    if changes.is_empty() {
        return "\u{2014}".into();
    }
    let mut sorted = changes.to_vec();
    sorted.sort_unstable();
    let len = sorted.len();
    let median = f64::midpoint(sorted[(len - 1) / 2] as f64, sorted[len / 2] as f64);
    if median == 0.0 {
        "0".into()
    } else if median.fract() == 0.0 {
        format!("{:+.0}", median)
    } else {
        format!("{:+}", median)
    }
}

fn spread(scores: impl Iterator<Item = f64>) -> String {
    let mut scores: Vec<_> = scores.collect();
    scores.sort_by(f64::total_cmp);
    let len = scores.len();
    if len == 0 {
        return "— (0)".into();
    }
    let median = f64::midpoint(scores[(len - 1) / 2], scores[len / 2]);
    format!(
        "{median:.6} [{:.6}, {:.6}] ({len})",
        scores[0],
        scores[len - 1]
    )
}

#[test]
fn averages_mrr_at_eight_and_hits_at_one_and_three_including_misses() {
    let mut metrics = Metrics::default();
    assert_eq!(metrics.means(), None);
    let expected = ["expected".into(), "alternative".into()];
    for order in [
        &["alternative", "expected"][..],
        &["other", "expected"],
        &["one", "two", "expected"],
        &["one", "two", "three", "expected"],
        &["1", "2", "3", "4", "5", "6", "7", "expected"],
        &["1", "2", "3", "4", "5", "6", "7", "8", "expected"],
        &[],
    ] {
        metrics.observe(&expected, order.iter().copied());
    }
    assert_eq!(
        metrics.means(),
        Some((
            (1.0 + 0.5 + 1.0 / 3.0 + 0.25 + 0.125) / 7.0,
            1.0 / 7.0,
            3.0 / 7.0,
        ))
    );
}

#[test]
fn no_answer_rows_count_emitted_hits_but_do_not_affect_relevance_means() {
    let mut metrics = Metrics::default();
    metrics.observe(&[], ["irrelevant", "also irrelevant"].into_iter());
    metrics.observe(&[], [].into_iter());
    assert_eq!((metrics.false_positives, metrics.no_answer), (1, 2));
    assert_eq!(metrics.means(), None);
    metrics.observe(&["expected".into()], ["expected"].into_iter());
    assert_eq!(metrics.means(), Some((1.0, 1.0, 1.0)));
    assert_eq!((metrics.false_positives, metrics.no_answer), (1, 2));
}

#[test]
fn describes_score_spread_with_even_and_odd_medians() {
    assert_eq!(spread([].into_iter()), "— (0)");
    assert_eq!(
        spread([4.0, -1.0, 1.0, 2.0].into_iter()),
        "1.500000 [-1.000000, 4.000000] (4)"
    );
    assert_eq!(
        spread([0.0, 8.0, -3.0].into_iter()),
        "0.000000 [-3.000000, 8.000000] (3)"
    );
}

#[test]
fn evaluation_report_counts_each_rerank_fallback_cause() {
    let mut summary = Summary::default();
    for cause in ["timeout (1500 ms)", "no rerank lane", "timeout (1500 ms)"] {
        assert_eq!(summary.observe_rerank(Err(cause.into())), None);
    }
    let mut report = String::new();
    summary.write_section(&mut report, "Recorded pairs");
    assert!(
        report.contains("Rerank: 0/3 returned scores: 1 × no rerank lane, 2 × timeout (1500 ms).")
    );

    assert_eq!(summary.observe_rerank(Ok(0.75)), Some(0.75));
    report.clear();
    summary.write_section(&mut report, "Recorded pairs");
    assert!(
        report.contains("Rerank: 1/4 returned scores: 1 × no rerank lane, 2 × timeout (1500 ms).")
    );
}

#[test]
fn per_skill_breakdown_aggregates_mrr_and_hit1_with_synthetic_probes() {
    fn exp(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    let mut summary = Summary::default();
    summary.observe_rankings(
        &exp(&["skill-a"]),
        &["skill-a", "other"],
        &["other", "skill-a"],
        &["skill-a", "other"],
    );
    summary.observe_rankings(
        &exp(&["skill-a"]),
        &["x", "y"],
        &["x", "y", "skill-a"],
        &["x", "y"],
    );
    summary.observe_rankings(
        &exp(&["skill-b"]),
        &["skill-b"],
        &["skill-b"],
        &["other", "skill-b"],
    );
    // A query with two expected ids counts once toward each skill row.
    summary.observe_rankings(
        &exp(&["skill-a", "skill-b"]),
        &["skill-b", "skill-a"],
        &["other", "skill-a", "skill-b"],
        &["skill-a", "skill-b"],
    );
    summary.observe_rankings(&[], &["skill-a"], &["skill-a"], &["skill-a"]);

    let skill_a = summary.per_skill.get("skill-a").expect("skill-a row");
    assert_eq!(skill_a.words.answered, 3);
    let (mrr, hit1, _) = skill_a.words.means().unwrap();
    assert!((mrr - 0.5).abs() < 1e-12, "{mrr}");
    assert!((hit1 - 1.0 / 3.0).abs() < 1e-12, "{hit1}");
    let (mrr, hit1, _) = skill_a.fused.means().unwrap();
    assert!((mrr - (0.5 + 1.0 / 3.0 + 0.5) / 3.0).abs() < 1e-12, "{mrr}");
    assert_eq!(hit1, 0.0);
    let (mrr, hit1, _) = skill_a.reranked.means().unwrap();
    assert!((mrr - 2.0 / 3.0).abs() < 1e-12, "{mrr}");
    assert!((hit1 - 2.0 / 3.0).abs() < 1e-12, "{hit1}");

    let skill_b = summary.per_skill.get("skill-b").expect("skill-b row");
    assert_eq!(skill_b.words.answered, 2);
    assert_eq!(skill_b.words.means(), Some((1.0, 1.0, 1.0)));

    assert_eq!(summary.words.answered, 4);
    assert_eq!(summary.words.no_answer, 1);
    assert_eq!(
        summary.movement.up.len() + summary.movement.same.len() + summary.movement.down.len(),
        4,
    );
}

#[test]
fn rerank_movement_counts_up_down_and_same_with_miss_as_nine() {
    fn exp(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    let mut summary = Summary::default();
    let expected = exp(&["move-skill"]);
    summary.observe_rankings(
        &expected,
        &["move-skill"],
        &["other", "move-skill"],
        &["move-skill", "other"],
    );
    summary.observe_rankings(&expected, &["other"], &["other"], &["other", "move-skill"]);
    summary.observe_rankings(
        &expected,
        &["move-skill"],
        &["move-skill"],
        &["a", "b", "move-skill"],
    );
    summary.observe_rankings(
        &expected,
        &["move-skill"],
        &["other", "move-skill"],
        &["other"],
    );
    summary.observe_rankings(&expected, &["move-skill"], &["move-skill"], &["move-skill"]);
    summary.observe_rankings(&expected, &["other"], &["other"], &["different"]);

    assert_eq!(summary.movement.up, vec![1, 7]);
    assert_eq!(summary.movement.down, vec![-2, -7]);
    assert_eq!(summary.movement.same, vec![0, 0]);
    assert_eq!(format_median_change(&summary.movement.up), "+4");
    assert_eq!(format_median_change(&summary.movement.down), "-4.5");
    assert_eq!(format_median_change(&summary.movement.same), "0");
    assert_eq!(format_median_change(&[]), "\u{2014}");
}

#[test]
fn report_shows_skill_ids_and_movement_without_query_text() {
    fn exp(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    let mut summary = Summary::default();
    summary.observe_rankings(
        &exp(&["spec-campaigns"]),
        &["spec-campaigns"],
        &["spec-campaigns"],
        &["work-tool", "spec-campaigns"],
    );
    summary.observe_rankings(
        &exp(&["work-tool"]),
        &["other"],
        &["work-tool"],
        &["work-tool"],
    );
    let mut report = String::new();
    summary.write_section(&mut report, "Synthetic judgments");
    assert!(report.contains("| Words only | 0.500000 | 0.500000 | 0.500000 | 0 / 0 |"));
    assert!(report.contains("| Fused | 1.000000 | 1.000000 | 1.000000 | 0 / 0 |"));
    assert!(report.contains("| Fused + Synapse rerank | 0.750000 | 0.500000 | 1.000000 | 0 / 0 |"));
    assert!(report.contains("### Per expected skill (answerable only)"));
    assert!(report.contains("### Rerank movement vs fused (answerable only)"));
    assert!(report.contains(
        "| spec-campaigns | 1 | 1.000000 | 1.000000 | 1.000000 | 1.000000 | 0.500000 | 0.000000 |"
    ));
    assert!(report.contains(
        "| work-tool | 1 | 0.000000 | 0.000000 | 1.000000 | 1.000000 | 1.000000 | 1.000000 |"
    ));
    assert!(report.contains("| Moved down | 1 | -1 |"));
    assert!(report.contains("| No change | 1 | 0 |"));
    // Recorded queries are private: only skill ids and numbers reach the report.
    assert!(!report.contains("secret recorded query about session status"));
}
