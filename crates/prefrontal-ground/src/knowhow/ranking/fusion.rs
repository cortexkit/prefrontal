use std::collections::HashMap;

use prefrontal_core_store::knowhow_vectors::PieceKind;

use super::super::{cache::CurrentVector, tokenize, SearchPlan, Skill};

const RRF_K: f64 = 60.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueryShape {
    NaturalLanguage,
    Identifier,
}

impl QueryShape {
    pub(super) fn classify(query: &str) -> Self {
        let query = query.trim();
        if query.is_empty() || whole_quoted_literal(query) {
            return Self::Identifier;
        }
        if query.ends_with('?') {
            return Self::NaturalLanguage;
        }
        let mut words = query.split_whitespace();
        let lead = words.next().unwrap_or_default();
        if words.clone().next().is_none() && path_or_symbol(lead) {
            return Self::Identifier;
        }
        let bare_word = |word: &str| {
            word.chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_'))
                && word.chars().any(char::is_alphanumeric)
        };
        if bare_word(lead)
            && !natural_language_lead(&lead.to_ascii_lowercase())
            && words.clone().take(3).count() < 3
            && words.all(bare_word)
        {
            Self::Identifier
        } else {
            Self::NaturalLanguage
        }
    }

    pub(super) fn weights(self) -> [f64; 4] {
        match self {
            Self::NaturalLanguage => [0.25, 0.10, 0.40, 0.25],
            Self::Identifier => [0.50, 0.20, 0.20, 0.10],
        }
    }
}

fn whole_quoted_literal(query: &str) -> bool {
    let Some(quote @ ('"' | '\'' | '`')) = query.chars().next() else {
        return false;
    };
    let Some(interior) = query
        .strip_prefix(quote)
        .and_then(|s| s.strip_suffix(quote))
    else {
        return false;
    };
    let mut escaped = false;
    for c in interior.chars() {
        if !escaped && c == quote {
            return false;
        }
        escaped = !escaped && c == '\\';
    }
    !escaped
}

fn path_or_symbol(word: &str) -> bool {
    word.contains(['/', '\\'])
        || word.contains("::")
        || word.trim_end_matches('.').contains('.')
        || word.ends_with("()")
        || word.starts_with(['@', '$', '#'])
}

fn natural_language_lead(word: &str) -> bool {
    matches!(
        word,
        "add"
            | "am"
            | "are"
            | "build"
            | "can"
            | "check"
            | "compare"
            | "configure"
            | "could"
            | "create"
            | "debug"
            | "delete"
            | "did"
            | "do"
            | "does"
            | "enable"
            | "explain"
            | "find"
            | "fix"
            | "get"
            | "has"
            | "have"
            | "help"
            | "how"
            | "install"
            | "is"
            | "list"
            | "make"
            | "may"
            | "open"
            | "please"
            | "read"
            | "remove"
            | "run"
            | "set"
            | "should"
            | "show"
            | "start"
            | "stop"
            | "tell"
            | "update"
            | "use"
            | "was"
            | "were"
            | "what"
            | "when"
            | "where"
            | "which"
            | "who"
            | "why"
            | "will"
            | "would"
            | "write"
    )
}

pub(super) fn fuse<'a>(
    plan: &'a SearchPlan,
    query: &str,
    shape: QueryShape,
    query_vector: &[f32],
    vectors: &[CurrentVector],
) -> (Vec<&'a Skill>, Option<f64>, bool) {
    fuse_entries(plan, query, shape, query_vector, vectors, |_| true)
}

pub(super) fn fuse_entries<'a>(
    plan: &'a SearchPlan,
    query: &str,
    shape: QueryShape,
    query_vector: &[f32],
    vectors: &[CurrentVector],
    included: impl Fn(&Skill) -> bool,
) -> (Vec<&'a Skill>, Option<f64>, bool) {
    let mut candidates: Vec<_> = plan
        .entries
        .iter()
        .filter(|skill| included(skill) && !plan.pinned_ids.contains(&skill.id))
        .collect();
    candidates.sort_unstable_by(|a, b| a.id.cmp(&b.id));

    let tokens = tokenize(query);
    let query = query.to_ascii_lowercase();
    let title_words = ranked_list(candidates.len(), |i| {
        let skill = candidates[i];
        let mut score = word_score(&skill.title, &query, &tokens)
            + word_score(&skill.oneliner, &query, &tokens);
        if skill.source == super::online_catalog::SOURCE {
            if let Some(name) = &skill.name {
                score += word_score(name, &query, &tokens);
            }
        }
        (score > 0).then_some(score as f64)
    });
    let body_words = ranked_list(candidates.len(), |i| {
        let score = word_score(&candidates[i].body, &query, &tokens);
        (score > 0).then_some(score as f64)
    });

    let similarities: HashMap<_, _> = vectors
        .iter()
        .filter_map(|vector| {
            cosine(query_vector, &vector.values)
                .map(|score| ((vector.skill_id.as_str(), vector.kind), score))
        })
        .collect();
    let vector_list = |kind| {
        ranked_list(candidates.len(), |i| {
            similarities
                .get(&(candidates[i].id.as_str(), kind))
                .copied()
        })
    };
    let title_vectors = vector_list(PieceKind::TitleAndSummary);
    let whole_vectors = vector_list(PieceKind::WholeSkill);
    let used_vectors = !title_vectors.is_empty() || !whole_vectors.is_empty();

    let weights = shape.weights();
    let (order, top_score) = reciprocal_rank_fusion(
        candidates.len(),
        [&title_words, &body_words, &title_vectors, &whole_vectors],
        weights,
        // Some skills can't be in every list: a plugin's skill is known by its title and
        // summary alone, and a skill that was just installed has no vectors until the
        // first search has started to compute them. Without this, even the exact answer
        // would rank behind every skill that is somewhere in all four.
        |i| {
            let skill = candidates[i];
            let has_vector = |kind| similarities.contains_key(&(skill.id.as_str(), kind));
            [
                true,
                !skill.body.is_empty(),
                has_vector(PieceKind::TitleAndSummary),
                has_vector(PieceKind::WholeSkill),
            ]
            .into_iter()
            .zip(weights)
            .filter_map(|(listed, weight)| listed.then_some(weight))
            .sum()
        },
    );
    (
        order.into_iter().map(|i| candidates[i]).collect(),
        top_score,
        used_vectors,
    )
}

fn word_score(text: &str, query: &str, tokens: &[String]) -> usize {
    let text = text.to_ascii_lowercase();
    let phrase = if text == query {
        1_000
    } else if text.contains(query) {
        500
    } else {
        0
    };
    phrase
        + 20 * tokens
            .iter()
            .filter(|token| text.contains(token.as_str()))
            .count()
}

fn cosine(query: &[f32], piece: &[f32]) -> Option<f64> {
    if query.len() != piece.len() {
        return None;
    }
    let (dot, q_sq, p_sq) =
        query
            .iter()
            .zip(piece)
            .fold((0.0, 0.0, 0.0), |(dot, q_sq, p_sq), (&q, &p)| {
                let (q, p) = (f64::from(q), f64::from(p));
                (dot + q * p, q_sq + q * q, p_sq + p * p)
            });
    let score = dot / (q_sq.sqrt() * p_sq.sqrt());
    score.is_finite().then_some(score)
}

fn ranked_list(candidate_count: usize, mut score: impl FnMut(usize) -> Option<f64>) -> Vec<usize> {
    let mut scored: Vec<_> = (0..candidate_count)
        .filter_map(|index| score(index).map(|value| (index, value)))
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
    scored.into_iter().map(|(index, _)| index).collect()
}

/// `reachable` is the share of the weights a candidate can get at all.
fn reciprocal_rank_fusion(
    candidate_count: usize,
    lists: [&[usize]; 4],
    weights: [f64; 4],
    reachable: impl Fn(usize) -> f64,
) -> (Vec<usize>, Option<f64>) {
    let mut scores = vec![0.0; candidate_count];
    for (list, weight) in lists.into_iter().zip(weights) {
        for (index, &candidate) in list.iter().enumerate() {
            scores[candidate] += weight / (RRF_K + 1.0 + index as f64);
        }
    }
    for (candidate, score) in scores.iter_mut().enumerate() {
        *score /= reachable(candidate);
    }
    // Keep candidates with no signal in the tail, ordered by skill id.
    let mut order: Vec<_> = (0..candidate_count).collect();
    order.sort_by(|&a, &b| scores[b].total_cmp(&scores[a]));
    let top_score = order.first().map(|&i| scores[i]);
    (order, top_score)
}

#[cfg(test)]
mod tests;
