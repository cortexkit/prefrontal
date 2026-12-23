//! The targeted gather a spec campaign runs between panel rounds.
//!
//! A member or the aggregator that cannot judge the spec without a repository fact
//! files a `needs_evidence` finding (a question plus where to look) instead of a
//! blocking finding about an unchecked fact. After the round's merge opens the next
//! round, core asks those questions of one gather at the campaign's pinned commit,
//! appends the resulting evidence to the campaign package before any panel seat of
//! the next round is prepared, and records which questions it answered. Answered
//! findings leave the carried ledger; unanswered ones are carried with the gather's
//! reason. A per-campaign cap of three gathers bounds repetition.

use std::collections::{BTreeMap, BTreeSet};

use prefrontal_core::campaign::SpecFinding;
use prefrontal_core::consult::types::{ConsultKind, ConsultPhase, LlmAttemptRecord};
use prefrontal_core::evidence::types::LineRange;
use prefrontal_core_store::{
    SpecEvidenceRegatherRecord, SpecRegatherAnswer, SpecRegatherQuestion,
    SpecRegatherSnippetSource, SpecRegatherUnanswered,
};
use serde_json::{json, Value};

use crate::gather_evidence::{final_output::GatherFinalSnippet, runtime::merge_snippet_groups};

pub use prefrontal_core_store::SPEC_EVIDENCE_REGATHER_SUBJECT;

/// At most this many targeted gathers run for one campaign.
pub const SPEC_EVIDENCE_REGATHER_MAX_GATHERS: usize = 3;

/// Reason carried by questions the budget stopped from being asked.
pub const SPEC_EVIDENCE_REGATHER_BUDGET_REASON: &str =
    "the campaign's targeted-gather budget is spent";
/// Reason carried by questions a gather reply did not mention at all.
pub const SPEC_EVIDENCE_REGATHER_UNADDRESSED_REASON: &str =
    "the gather did not address this question";

/// Registry-context keys the prepared attempt carries for its harvest: the
/// questions it was asked and the round that asked them.
pub const SPEC_REGATHER_QUESTIONS_CONTEXT_KEY: &str = "specRegatherQuestions";
pub const SPEC_REGATHER_SOURCE_ROUND_CONTEXT_KEY: &str = "specRegatherSourceRound";

/// The questions and asking round a targeted gather attempt was prepared with.
pub fn spec_regather_attempt_questions(
    attempt: &LlmAttemptRecord,
) -> Option<(i64, Vec<SpecRegatherQuestion>)> {
    let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
    let source_round = context
        .get(SPEC_REGATHER_SOURCE_ROUND_CONTEXT_KEY)?
        .as_i64()?;
    let questions =
        serde_json::from_value(context.get(SPEC_REGATHER_QUESTIONS_CONTEXT_KEY)?.clone()).ok()?;
    Some((source_round, questions))
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Test stand-in for the routing module's gather route choice.
    static ROUTE_FOR_TEST: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_spec_regather_route_for_test(route_key: Option<&str>) {
    ROUTE_FOR_TEST.with(|slot| *slot.borrow_mut() = route_key.map(str::to_string));
}

#[cfg(any(test, feature = "test-support"))]
pub fn spec_regather_route_for_test() -> Option<String> {
    ROUTE_FOR_TEST.with(|slot| slot.borrow().clone())
}

/// True for the targeted gather attempt: it runs in the fanout phase under its
/// own subject and is a gather, not a panel seat.
pub fn is_spec_evidence_regather(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
) -> bool {
    kind == ConsultKind::Spec
        && phase == ConsultPhase::Fanout
        && subject_key == SPEC_EVIDENCE_REGATHER_SUBJECT
}

/// The questions a round's ledger asks, keyed by the asking finding's ledger
/// coordinate so the answers map straight back to findings.
pub fn spec_regather_questions(round: i64, findings: &[SpecFinding]) -> Vec<SpecRegatherQuestion> {
    findings
        .iter()
        .enumerate()
        .filter_map(|(index, finding)| {
            finding
                .evidence_question()
                .map(|(question, where_to_look)| SpecRegatherQuestion {
                    id: format!("r{round}#{index}"),
                    question: question.trim().to_string(),
                    where_to_look: where_to_look.trim().to_string(),
                })
        })
        .collect()
}

/// Repoint literal repository paths in prose hints for execution, without changing
/// the stored questions or treating relative paths and symbols as path addresses.
pub fn spec_regather_execution_questions(
    questions: &[SpecRegatherQuestion],
    live_root: &str,
    evidence_root: &str,
) -> Vec<SpecRegatherQuestion> {
    if live_root.is_empty() || live_root == evidence_root {
        return questions.to_vec();
    }
    let boundary = |ch: char| {
        ch.is_whitespace()
            || matches!(
                ch,
                '\'' | '"' | '`' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';' | ':'
            )
    };
    questions
        .iter()
        .map(|question| {
            let hint = &question.where_to_look;
            let mut rebased = String::new();
            let mut copied = 0;
            for (start, _) in hint.match_indices(live_root) {
                let end = start + live_root.len();
                let starts_path = hint[..start].chars().next_back().is_none_or(boundary);
                let ends_root = hint[end..]
                    .chars()
                    .next()
                    .is_none_or(|ch| ch == '/' || boundary(ch));
                if starts_path && ends_root {
                    rebased.push_str(&hint[copied..start]);
                    rebased.push_str(evidence_root);
                    copied = end;
                }
            }
            rebased.push_str(&hint[copied..]);
            SpecRegatherQuestion {
                where_to_look: rebased,
                ..question.clone()
            }
        })
        .collect()
}

/// The gather request: answer these questions from the repository, with the
/// question ids the reply's `answers` and `unanswered` must use.
pub fn spec_regather_prompt(questions: &[SpecRegatherQuestion]) -> String {
    let listed = questions
        .iter()
        .map(|question| {
            let mut line = format!("- questionId {}: {}", question.id, question.question);
            if !question.where_to_look.is_empty() {
                line.push_str(&format!("\n  Where to look: {}", question.where_to_look));
            }
            line
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "TARGETED GATHER BETWEEN SPEC ROUNDS\nThe specification panel could not judge the draft without the repository facts below. Gather only the evidence that settles them. Read the named places first, then follow the code as far as each answer needs. Do not review the specification.\n\nQUESTIONS\n{listed}\n\nReply with the single JSON object described in your instructions. For every question, either add an answer with its exact questionId, a statement of the fact, and citations to snippet ids from this reply, or list it under unanswered with its questionId and the reason."
    )
}

/// Match a gather reply's answers to the questions it was asked. An answer to an
/// unknown id is dropped; a question the reply neither answered nor listed as
/// unanswered is carried as unanswered.
pub fn spec_regather_outcome(
    questions: &[SpecRegatherQuestion],
    answers: impl IntoIterator<Item = (String, String, Vec<String>)>,
    unanswered: impl IntoIterator<Item = (String, String)>,
) -> (Vec<SpecRegatherAnswer>, Vec<SpecRegatherUnanswered>) {
    let asked = questions
        .iter()
        .map(|question| question.id.as_str())
        .collect::<BTreeSet<_>>();
    let mut answered = BTreeMap::new();
    for (id, statement, citations) in answers {
        let id = id.trim().to_string();
        if asked.contains(id.as_str()) && !statement.trim().is_empty() {
            answered.entry(id.clone()).or_insert(SpecRegatherAnswer {
                id,
                statement,
                citations,
            });
        }
    }
    let mut reasons = BTreeMap::new();
    for (id, reason) in unanswered {
        let id = id.trim().to_string();
        if asked.contains(id.as_str()) && !answered.contains_key(&id) {
            reasons.entry(id).or_insert(reason);
        }
    }
    let mut open = Vec::new();
    for question in questions {
        if answered.contains_key(&question.id) {
            continue;
        }
        open.push(SpecRegatherUnanswered {
            id: question.id.clone(),
            reason: reasons
                .remove(&question.id)
                .unwrap_or_else(|| SPEC_EVIDENCE_REGATHER_UNADDRESSED_REASON.to_string()),
        });
    }
    let answered = questions
        .iter()
        .filter_map(|question| answered.remove(&question.id))
        .collect();
    (answered, open)
}

/// Merge the pointers to stage while retaining the original IDs and ranges.
/// Keep the aliases out of staged JSON: retries must reproduce those bytes.
pub(crate) fn merge_regather_snippets(
    snippets: &mut Vec<GatherFinalSnippet>,
    can_coalesce: impl FnMut(&str, u32, u32) -> bool,
) -> Vec<SpecRegatherSnippetSource> {
    let originals = std::mem::take(snippets);
    let range = |snippet: &GatherFinalSnippet| LineRange {
        start_line: snippet.start_line,
        end_line: snippet.end_line,
    };
    let mut sources = Vec::new();
    *snippets = merge_snippet_groups(&originals, can_coalesce, |merged, members| {
        sources.push(SpecRegatherSnippetSource {
            path: merged.path.clone(),
            merged_id: merged.id.clone(),
            merged_range: range(merged),
            originals: members
                .iter()
                .map(|member| (member.id.clone(), range(member)))
                .collect(),
        });
    });
    sources
}

/// The campaign's targeted gather count so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpecRegatherSpend {
    pub gathers: usize,
}

impl SpecRegatherSpend {
    pub fn of<'a>(attempts: impl IntoIterator<Item = &'a LlmAttemptRecord>) -> Self {
        let mut rounds = BTreeSet::new();
        for attempt in attempts
            .into_iter()
            .filter(|attempt| attempt.subject_key == SPEC_EVIDENCE_REGATHER_SUBJECT)
        {
            rounds.insert(attempt.round);
        }
        Self {
            gathers: rounds.len(),
        }
    }

    pub fn exhausted(self) -> bool {
        self.gathers >= SPEC_EVIDENCE_REGATHER_MAX_GATHERS
    }
}

/// How the targeted gather settled one carried finding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpecRegatherDisposition {
    Answered,
    Unanswered(String),
}

/// Per-coordinate dispositions from the gather that followed `record.source_round`.
pub fn spec_regather_dispositions(
    record: Option<&SpecEvidenceRegatherRecord>,
) -> BTreeMap<String, SpecRegatherDisposition> {
    let Some(record) = record else {
        return BTreeMap::new();
    };
    let mut dispositions = BTreeMap::new();
    for answer in &record.answered {
        dispositions.insert(answer.id.clone(), SpecRegatherDisposition::Answered);
    }
    for open in &record.unanswered {
        dispositions
            .entry(open.id.clone())
            .or_insert_with(|| SpecRegatherDisposition::Unanswered(open.reason.clone()));
    }
    dispositions
}

/// The aggregator's account of the targeted gather that fed this round: what it
/// answered, what it could not, and the evidence it added.
pub fn spec_regather_aggregator_block(
    record: &SpecEvidenceRegatherRecord,
    package: &str,
) -> String {
    let question = |id: &str| {
        record
            .questions
            .iter()
            .find(|question| question.id == id)
            .map(|question| question.question.as_str())
            .unwrap_or("")
    };
    let answered = record
        .answered
        .iter()
        .map(|answer| {
            format!(
                "- {}: {}\n  Answer: {} [{}]",
                answer.id,
                question(&answer.id),
                answer.statement,
                answer.citations.join(", ")
            )
        })
        .collect::<Vec<_>>();
    let open = record
        .unanswered
        .iter()
        .map(|open| {
            format!(
                "- {}: {} (not answered: {})",
                open.id,
                question(&open.id),
                open.reason
            )
        })
        .collect::<Vec<_>>();
    let list = |lines: Vec<String>| {
        if lines.is_empty() {
            "none".to_string()
        } else {
            lines.join("\n")
        }
    };
    let package = if record.unit_ids.is_empty() {
        "none".to_string()
    } else {
        package.trim_end().to_string()
    };
    format!(
        "TARGETED EVIDENCE FOR THIS ROUND\nRound {}'s needs_evidence findings asked the questions below, and a gather at the pinned commit read the repository for them. An answered question is settled by the evidence; do not re-file it. An unanswered one stays open.\nAnswered:\n{}\nNot answered:\n{}\nEvidence added:\n{package}",
        record.source_round,
        list(answered),
        list(open),
    )
}

/// The campaign view of the gather cap and every targeted gather so far.
pub fn spec_regather_view(
    spend: SpecRegatherSpend,
    records: &[SpecEvidenceRegatherRecord],
) -> Value {
    json!({
        "gathersUsed": spend.gathers,
        "gathersMax": SPEC_EVIDENCE_REGATHER_MAX_GATHERS,
        "exhausted": spend.exhausted(),
        "rounds": records.iter().map(|record| json!({
            "sourceRound": record.source_round,
            "outcome": record.outcome,
            "attemptId": record.attempt_id,
            "questions": record.questions.len(),
            "answered": record.answered.iter().map(|answer| &answer.id).collect::<Vec<_>>(),
            "unanswered": record.unanswered.iter().map(|open| json!({"id": open.id, "reason": open.reason})).collect::<Vec<_>>(),
            "evidenceUnits": record.unit_ids,
            "reason": record.reason,
        })).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::campaign::{SpecEvidenceNeed, SpecFindingCategory};

    fn needs(question: &str, where_to_look: &str) -> SpecFinding {
        SpecFinding {
            id: None,
            category: SpecFindingCategory::NeedsEvidence,
            detail: "cannot judge".to_string(),
            blocking: false,
            section: Some("design".to_string()),
            evidence_need: Some(SpecEvidenceNeed {
                question: question.to_string(),
                where_to_look: where_to_look.to_string(),
            }),
        }
    }

    #[test]
    fn execution_questions_rebase_whole_live_root_paths_without_changing_prose_or_identity() {
        let hints = [
            ("/live/subconscious/crates/daemon/src/lib.rs", "/frozen/evidence/crates/daemon/src/lib.rs"),
            ("/live/subconscious", "/frozen/evidence"),
            ("Read /live/subconscious/crates/daemon/src/lib.rs first.", "Read /frozen/evidence/crates/daemon/src/lib.rs first."),
            ("[/live/subconscious/src/a.rs, /live/subconscious/src/b.rs; /live/subconscious]", "[/frozen/evidence/src/a.rs, /frozen/evidence/src/b.rs; /frozen/evidence]"),
            ("/live/subconscious-old/src/lib.rs", "/live/subconscious-old/src/lib.rs"),
            ("crates/daemon/src/lib.rs", "crates/daemon/src/lib.rs"),
            ("Read `/live/subconscious` and /live/subconscious-old, then /live/subconscious/src/lib.rs.", "Read `/frozen/evidence` and /live/subconscious-old, then /frozen/evidence/src/lib.rs."),
            ("/other/live/subconscious/src/lib.rs", "/other/live/subconscious/src/lib.rs"),
        ];
        let questions: Vec<_> = hints
            .iter()
            .enumerate()
            .map(|(index, (hint, _))| SpecRegatherQuestion {
                id: format!("r2#{index}"),
                question: "What does /live/subconscious implement?".into(),
                where_to_look: (*hint).into(),
            })
            .collect();
        let original = questions.clone();
        let execution =
            spec_regather_execution_questions(&questions, "/live/subconscious", "/frozen/evidence");
        for ((actual, original), (_, expected)) in execution.iter().zip(&original).zip(hints) {
            assert_eq!(actual.where_to_look, expected);
            assert_eq!(actual.id, original.id);
            assert_eq!(actual.question, original.question);
        }
        assert_eq!(questions, original);
    }

    #[test]
    fn questions_carry_ledger_coordinates_and_skip_other_findings() {
        let mut blocker = needs("x", "");
        blocker.category = SpecFindingCategory::Coherence;
        blocker.evidence_need = None;
        let questions =
            spec_regather_questions(2, &[blocker, needs("What is RETRIES?", "src/fact.rs")]);
        assert_eq!(
            questions,
            vec![SpecRegatherQuestion {
                id: "r2#1".to_string(),
                question: "What is RETRIES?".to_string(),
                where_to_look: "src/fact.rs".to_string(),
            }]
        );
        let prompt = spec_regather_prompt(&questions);
        assert!(
            prompt.contains("questionId r2#1: What is RETRIES?"),
            "{prompt}"
        );
        assert!(prompt.contains("Where to look: src/fact.rs"), "{prompt}");
    }

    #[test]
    fn gather_instructions_preserve_regather_question_ids() {
        let row = prefrontal_base::persona::role::inventory::find("spec.gather").unwrap();
        let instructions = prefrontal_base::persona::role::inventory::render_fixture_row(row);
        let questions = vec![
            SpecRegatherQuestion {
                id: "r0#12".to_string(),
                question: "What is the inline token limit?".to_string(),
                where_to_look: "src/limit.rs".to_string(),
            },
            SpecRegatherQuestion {
                id: "r0#20".to_string(),
                question: "Which session owns the call?".to_string(),
                where_to_look: "src/session.rs".to_string(),
            },
        ];
        let prompt = spec_regather_prompt(&questions);

        assert!(instructions.contains("You gather evidence for a specification review."));
        assert!(instructions.contains("OUTPUT CONTRACT (Spec Gather Reply)"));
        assert!(
            instructions.contains("Use each question's exact `questionId` from the request in both `answers` and `unanswered`; do not renumber questions that already have ids."),
            "{instructions}"
        );
        assert!(
            instructions.contains("Only when the request supplies no question ids, use `q1`, `q2`"),
            "{instructions}"
        );
        assert!(prompt.contains("questionId r0#12: What is the inline token limit?"));
        assert!(prompt.contains("questionId r0#20: Which session owns the call?"));
        assert!(prompt.contains("either add an answer with its exact questionId"));
        assert!(prompt.contains("or list it under unanswered with its questionId"));
    }

    #[test]
    fn reply_using_regather_prompt_ids_is_recorded_without_positional_aliases() {
        let questions = vec![SpecRegatherQuestion {
            id: "r0#12".to_string(),
            question: "What is the inline token limit?".to_string(),
            where_to_look: "src/limit.rs".to_string(),
        }];
        let prompt = spec_regather_prompt(&questions);
        assert!(prompt.contains("questionId r0#12: What is the inline token limit?"));

        let reply = prefrontal_base::gather::reply::decode_gather_reply(
            r#"```json
{
  "interpretation": "Inspect the inline limit.",
  "snippets": [{"id":"snippet-1","path":"src/limit.rs","startLine":24,"endLine":26}],
  "answers": [
    {"questionId":"r0#12","statement":"The limit is 8,000 estimated tokens.","citations":["snippet-1"]},
    {"questionId":"q1","statement":"A positional alias must not replace the requested id.","citations":["snippet-1"]}
  ]
}
```"#,
        )
        .unwrap();
        let (answered, open) = spec_regather_outcome(
            &questions,
            reply
                .answers
                .into_iter()
                .map(|answer| (answer.question_id, answer.statement, answer.citations)),
            [],
        );
        assert_eq!(
            answered,
            vec![SpecRegatherAnswer {
                id: "r0#12".to_string(),
                statement: "The limit is 8,000 estimated tokens.".to_string(),
                citations: vec!["snippet-1".to_string()],
            }]
        );
        assert!(open.is_empty());

        let (answered, open) = spec_regather_outcome(
            &questions,
            [("q1".to_string(), "Positional only.".to_string(), vec![])],
            [],
        );
        assert!(answered.is_empty());
        assert_eq!(open[0].id, "r0#12");
        assert_eq!(open[0].reason, SPEC_EVIDENCE_REGATHER_UNADDRESSED_REASON);
    }

    #[test]
    fn regather_merge_keeps_original_citation_ranges_without_changing_provenance() {
        let pointer = |id: &str, start_line, end_line| GatherFinalSnippet {
            id: id.into(),
            path: "facts.txt".into(),
            start_line,
            end_line,
            language: None,
            complete: None,
        };
        let mut snippets = vec![pointer("tail", 4, 8), pointer("head", 1, 5)];
        let sources = merge_regather_snippets(&mut snippets, |_, _, _| true);
        assert_eq!(snippets, [pointer("head", 1, 8)]);
        assert_eq!(sources[0].merged_id, "head");
        assert_eq!(
            sources[0].originals,
            [
                (
                    "head".into(),
                    LineRange {
                        start_line: 1,
                        end_line: 5
                    }
                ),
                (
                    "tail".into(),
                    LineRange {
                        start_line: 4,
                        end_line: 8
                    }
                ),
            ]
        );
        let staged =
            crate::gather_evidence::runtime::final_snippet_draft("test-head", snippets.remove(0));
        assert_eq!(
            staged.source.args,
            json!({
                "path":"facts.txt", "startLine":1, "endLine":8, "authoredBy":"model", "replySnippetId":"head",
            })
        );
    }

    #[test]
    fn an_answered_question_also_listed_unanswered_is_decoded_and_kept_answered() {
        let questions = spec_regather_questions(
            0,
            &[needs("What is RETRIES?", "src/fact.rs"), needs("b?", "")],
        );
        let text = r#"{"interpretation":"Find the retry ceiling.",
            "snippets":[{"id":"s1","path":"src/fact.rs","startLine":1,"endLine":1}],
            "answers":[{"questionId":"r0#0","statement":"RETRIES is 3.","citations":["s1"]}],
            "unanswered":[{"questionId":"r0#0","reason":"evidence_insufficient"},
                           {"questionId":"r0#1","reason":"evidence_insufficient"}]}"#;
        let (answered, open) = spec_regather_outcome(
            &questions,
            [(
                "r0#0".to_string(),
                "RETRIES is 3.".to_string(),
                vec!["s1".to_string()],
            )],
            [
                ("r0#0".to_string(), "evidence_insufficient".to_string()),
                ("r0#1".to_string(), "evidence_insufficient".to_string()),
            ],
        );
        assert_eq!(
            answered.iter().map(|a| a.id.as_str()).collect::<Vec<_>>(),
            ["r0#0"]
        );
        assert_eq!(
            open.iter().map(|o| o.id.as_str()).collect::<Vec<_>>(),
            ["r0#1"]
        );

        let (decoded, _) =
            crate::gather_evidence::final_output::parse_gather_final_output_with_repairs(text)
                .expect("the decoder accepts a reply the outcome matcher resolves");
        assert_eq!(decoded.snippets[0].id, "s1");
        assert_eq!(decoded.answers[0].question_id, "r0#0");
        assert_eq!(
            decoded
                .unanswered
                .iter()
                .map(|item| item.question_id.as_str())
                .collect::<Vec<_>>(),
            ["r0#1"]
        );
    }

    #[test]
    fn outcome_keeps_known_answers_and_carries_the_rest_with_reasons() {
        let questions =
            spec_regather_questions(0, &[needs("a?", ""), needs("b?", ""), needs("c?", "")]);
        let (answered, open) = spec_regather_outcome(
            &questions,
            [
                (
                    "r0#0".to_string(),
                    "A is 3.".to_string(),
                    vec!["s1".to_string()],
                ),
                ("r9#9".to_string(), "unknown id".to_string(), Vec::new()),
            ],
            [("r0#1".to_string(), "evidence_insufficient".to_string())],
        );
        assert_eq!(answered.len(), 1);
        assert_eq!(answered[0].id, "r0#0");
        assert_eq!(
            open,
            vec![
                SpecRegatherUnanswered {
                    id: "r0#1".to_string(),
                    reason: "evidence_insufficient".to_string()
                },
                SpecRegatherUnanswered {
                    id: "r0#2".to_string(),
                    reason: SPEC_EVIDENCE_REGATHER_UNADDRESSED_REASON.to_string()
                },
            ]
        );
    }
}
