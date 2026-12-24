use super::*;

#[test]
fn query_shape_examples() {
    use QueryShape::{Identifier as Id, NaturalLanguage as Language};
    let examples = [
        ("spec-campaigns", Id),
        ("turnstile signup", Id),
        ("board task ownership", Id),
        ("crates/prefrontal-ground/src/knowhow.rs", Id),
        (r"C:\tools\prefrontal.exe", Id),
        ("SearchPlan::from_entries", Id),
        ("resolve_search()", Id),
        (r#""exact phrase here""#, Id),
        (r#""a quote \"inside\" the literal?""#, Id),
        ("'a phrase of several words'", Id),
        ("`cargo fmt --all`", Id),
        ("", Id),
        (" \n\t ", Id),
        ("How do I start a spec campaign?", Language),
        ("set up turnstile", Language),
        ("Can I search", Language),
        ("turnstile signup?", Language),
        ("agent handoff after restart", Language),
        (r#""one" "two""#, Language),
    ];
    for (query, expected) in examples {
        assert_eq!(QueryShape::classify(query), expected, "{query:?}");
    }
}

fn skill(id: &str, title: &str, summary: &str, body: &str) -> Skill {
    Skill {
        id: id.into(),
        title: title.into(),
        name: None,
        oneliner: summary.into(),
        keywords: vec![],
        body: body.into(),
        source: "project".into(),
        root: Default::default(),
    }
}

#[test]
fn fusion_uses_each_piece_and_leaves_pins_and_missing_vectors_out_of_the_lists() {
    let query = "cortex topic";
    let mut pinned = skill("pinned", query, query, query);
    pinned.name = Some(query.into());
    let plan = SearchPlan::from_entries(
        vec![
            skill("title", "Overview", query, "Steps"),
            skill("semantic-whole", "Overview", "", "Steps"),
            skill("neutral", "Overview", "", "Steps"),
            skill("body", "Overview", "", query),
            skill("semantic-title", "Overview", "", "Steps"),
            pinned,
        ],
        query,
    );
    let vectors = [
        (
            "semantic-title",
            PieceKind::TitleAndSummary,
            vec![-2.0, 0.0],
        ),
        ("semantic-whole", PieceKind::WholeSkill, vec![0.0, 1.0]),
        ("pinned", PieceKind::TitleAndSummary, vec![1.0, 0.0]),
        ("neutral", PieceKind::WholeSkill, vec![0.0, 0.0]),
    ]
    .map(|(id, kind, values)| CurrentVector {
        skill_id: id.into(),
        kind,
        values,
    });
    let rank = |shape| {
        fuse(&plan, query, shape, &[1.0, 0.0], &vectors)
            .0
            .into_iter()
            .map(|skill| skill.id.as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rank(QueryShape::NaturalLanguage),
        [
            "title",
            "semantic-title",
            "semantic-whole",
            "body",
            "neutral"
        ]
    );
    assert_eq!(
        rank(QueryShape::Identifier),
        [
            "title",
            "body",
            "semantic-title",
            "semantic-whole",
            "neutral"
        ]
    );
}

/// Eight skills with their full text are close in every list. Only the plugin's skill is
/// about Sentry, and nothing but its title and summary is known.
#[test]
fn a_skill_known_by_its_summary_alone_wins_when_it_is_the_answer() {
    let query = "Create Sentry alerts using the workflow engine API";
    let mut entries = vec![
        skill(
            "plugin",
            "sentry-create-alert",
            "Create Sentry alerts using the workflow engine API",
            "",
        ),
        skill("plugin-other", "wrangler", "Deploy a Worker", ""),
    ];
    let mut vectors = vec![
        (
            "plugin".to_owned(),
            PieceKind::TitleAndSummary,
            vec![1.0, 0.0],
        ),
        (
            "plugin-other".to_owned(),
            PieceKind::TitleAndSummary,
            vec![0.0, 1.0],
        ),
    ];
    for i in 0..8 {
        let id = format!("file-{i}");
        entries.push(skill(
            &id,
            "The workflow engine",
            "Create a workflow",
            "Create alerts using the engine API",
        ));
        for kind in [PieceKind::TitleAndSummary, PieceKind::WholeSkill] {
            vectors.push((id.clone(), kind, vec![1.0, 1.0 + i as f32]));
        }
    }
    let plan = SearchPlan::from_entries(entries, query);
    assert!(plan.pinned_ids.is_empty());
    let vectors: Vec<_> = vectors
        .into_iter()
        .map(|(skill_id, kind, values)| CurrentVector {
            skill_id,
            kind,
            values,
        })
        .collect();
    for shape in [QueryShape::NaturalLanguage, QueryShape::Identifier] {
        let order: Vec<_> = fuse(&plan, query, shape, &[1.0, 0.0], &vectors)
            .0
            .into_iter()
            .map(|skill| skill.id.as_str())
            .collect();
        assert_eq!(order[0], "plugin", "{shape:?}: {order:?}");
        assert_eq!(order[9], "plugin-other", "{shape:?}: {order:?}");
    }
}

/// The first search after an installation runs before the new skill has vectors. All
/// other skills have them, and one of those is about email as well.
#[test]
fn a_skill_without_vectors_yet_wins_when_it_is_the_answer() {
    let query = "send an email with Gmail, drafts and threads";
    let vectors: Vec<_> = (0..8)
        .flat_map(|i| {
            [PieceKind::TitleAndSummary, PieceKind::WholeSkill].map(|kind| CurrentVector {
                skill_id: format!("file-{i}"),
                kind,
                values: vec![1.0, 1.0 + i as f32],
            })
        })
        .collect();
    let first = |summary: &str, body: &str, shape| {
        let mut entries = vec![skill("new", "New", summary, body)];
        for i in 0..8 {
            entries.push(skill(
                &format!("file-{i}"),
                "Email service",
                "Send an email from a Worker",
                "Send email with a binding",
            ));
        }
        let plan = SearchPlan::from_entries(entries, query);
        assert!(plan.pinned_ids.is_empty());
        fuse(&plan, query, shape, &[1.0, 0.0], &vectors).0[0]
            .id
            .clone()
    };
    for shape in [QueryShape::NaturalLanguage, QueryShape::Identifier] {
        let answer = "Read threads, write drafts and send an email with Gmail";
        assert_eq!(first(answer, "", shape), "new", "{shape:?}");
        assert_eq!(first(answer, "Gmail drafts and threads", shape), "new");
        // Being new is no advantage for a skill that only shares a common word.
        assert_eq!(first("Work with calendars", "", shape), "file-0");
    }
}

#[test]
fn rrf_uses_one_based_ranks_with_constant_sixty() {
    // Two rank-16 signals total 0.50/76, just above one rank-1 signal at 0.40/61.
    // At k=59 or with zero-based ranks those scores tie (or rank the singleton first).
    let mut list: Vec<_> = (2..17).collect();
    list.push(1);
    let (order, top_score) = reciprocal_rank_fusion(
        17,
        [&list, &[], &[0], &list],
        QueryShape::NaturalLanguage.weights(),
        |_| 1.0,
    );
    assert_eq!(&order[15..], &[1, 0]);
    assert_eq!(top_score, Some(0.25 / 61.0 + 0.25 / 61.0));
    assert_eq!(RRF_K, 60.0);
}

#[test]
fn cosine_compares_angles_and_omits_incompatible_or_zero_vectors() {
    assert_eq!(cosine(&[2.0, 0.0], &[0.5, 0.0]), Some(1.0));
    assert_eq!(cosine(&[2.0, 0.0], &[-0.5, 0.0]), Some(-1.0));
    assert_eq!(cosine(&[2.0, 0.0], &[0.0, 5.0]), Some(0.0));
    assert_eq!(cosine(&[2.0, 0.0], &[0.0, 0.0]), None);
    assert_eq!(cosine(&[2.0, 0.0], &[2.0]), None);
}
