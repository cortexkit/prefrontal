use super::*;
use crate::persona::template::is_known_context_reference;

#[test]
fn accepted_context_paths_have_vocabulary_entries() {
    // Include a few independently chosen probes so an accidentally removed
    // pattern does not silently remove both a path and its test case.
    let generated = ENTRIES
        .iter()
        .filter(|entry| entry.kinds.contains(&Head))
        .map(|entry| {
            entry
                .pattern
                .replace("<key>", "sample.key-1")
                .replace("<option_id>", "reply_style")
                .replace("**", "example.state.tools")
        })
        .map(|path| {
            // The legacy dot-string checker takes dot-separated segments. A key
            // containing a literal dot is tested below as an AST-derived segment.
            path.replace("sample.key-1", "sample_key-1")
        });
    let vocabulary = vocabulary(Head);
    for path in generated.chain(
        [
            "model.provider",
            "options.reply_style",
            "capabilities.example.state.tools",
            "config.substrates.workloads.work",
            "limits.sidekick_readers",
        ]
        .map(str::to_owned),
    ) {
        assert!(is_known_context_reference(&path), "{path}");
        let segments: Vec<_> = path.split('.').collect();
        assert!(
            vocabulary
                .entries
                .iter()
                .any(|entry| entry.matches(&segments)),
            "{path}"
        );
    }
    assert!(known_head_path(&["mcp", "linear.team"]));
    for rejected in [
        "mcp.linear.team",
        "model.typo",
        "options.reply.style",
        "limits.typo",
    ] {
        assert!(!is_known_context_reference(rejected), "{rejected}");
    }
}

#[test]
fn every_entry_has_a_title_and_a_listed_category() {
    let ids: Vec<_> = CATEGORIES.iter().map(|category| category.id).collect();
    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), ids.len(), "category ids repeat: {ids:?}");
    for category in CATEGORIES {
        assert!(!category.title.trim().is_empty(), "{}", category.id);
        assert!(!category.summary.trim().is_empty(), "{}", category.id);
    }
    for entry in ENTRIES {
        assert!(
            !entry.title.trim().is_empty(),
            "{} has no title",
            entry.pattern
        );
        assert!(
            ids.contains(&entry.category),
            "{} names unknown category {:?}",
            entry.pattern,
            entry.category
        );
    }
}

#[test]
fn served_categories_keep_list_order_and_skip_empty_ones() {
    for kind in ALL.iter().copied() {
        let served = vocabulary(kind);
        let expected: Vec<_> = CATEGORIES
            .iter()
            .filter(|category| {
                served
                    .entries
                    .iter()
                    .any(|entry| entry.category == category.id)
            })
            .copied()
            .collect();
        assert_eq!(served.categories, expected, "{kind:?}");
    }
    // Worker templates get no persona options, threads or limits, so those
    // headings must not appear for them.
    let worker: Vec<_> = vocabulary(CatalogWorker)
        .categories
        .iter()
        .map(|category| category.id)
        .collect();
    assert!(!worker.contains(&"options"), "{worker:?}");
    assert!(!worker.contains(&"threads_limits"), "{worker:?}");
    assert!(worker.contains(&"worker"), "{worker:?}");
}
