use super::*;
use crate::{knowhow, skill_inventory::*};

fn discover(project: &Path, shared: &Path, choices: StoredChoices) -> Inventory {
    let mut files = Vec::new();
    let mut unavailable_sources = std::collections::BTreeSet::new();
    for (directory, scope, prefix, kind) in [
        (
            project.join(LEGACY_SKILLS_DIR),
            FileScope::Project {
                checkout: project.into(),
            },
            LEGACY_SKILLS_DIR,
            SourceKind::Project,
        ),
        (
            shared.into(),
            FileScope::Shared {
                root: shared.into(),
            },
            "",
            SourceKind::Shared,
        ),
    ] {
        let (discovered, complete) = knowhow::scan_skill_directory(&directory, "");
        if !complete {
            unavailable_sources.insert(UnavailableSource::new(kind));
        }
        files.extend(discovered.into_iter().map(|(skill, _)| FileSkill {
            scope: scope.clone(),
            relative_folder: Path::new(prefix).join(&skill.id),
            metadata: SkillMetadata {
                readable_title: Some(skill.title),
                description: skill.oneliner,
            },
            marker: MarkerVerdict::Unmarked,
        }));
    }
    resolve(InventoryInputs {
        residence: "fixture-residence".into(),
        files,
        packages: Vec::new(),
        plugins: PluginListing::Unavailable,
        guide_keys: Vec::new(),
        persona: Vec::new(),
        choices,
        unavailable_sources,
    })
}

#[tokio::test(start_paused = true)]
async fn same_slug_origins_keep_independent_qualified_words_vectors_and_fetch() {
    let fixture = Fixture::new();
    let project = fixture.root().unwrap().canonicalize().unwrap();
    let shared = project.join("shared");
    let shared_entry = shared.join("overlap/SKILL.md");
    let entry = "---\nname: Juniper\ndescription: Sandbox orchard\n---\nShared body.";
    fs::create_dir_all(shared_entry.parent().unwrap()).unwrap();
    fs::write(&shared_entry, entry).unwrap();
    fixture.write("overlap", "name: Helium");

    let (provider, mut calls) = synapse();
    let identity = provider.identity();
    let mut choices = StoredChoices::default();
    let installed = Default::default();
    let full = discover(&project, &shared, choices.clone());
    let project_id = full.alias_owner("overlap").unwrap().view.id.clone();
    let shared_id = full
        .rows()
        .find(|row| row.view.id != project_id)
        .unwrap()
        .view
        .id
        .clone();
    let resolved = knowhow::ResolvedSearch::new(&full, &installed, "Sandbox orchard", Vec::new());
    let cached = |search: &knowhow::ResolvedSearch| {
        crate::knowhow::cache::load_entries(
            &fixture.store,
            search.entries.clone(),
            &identity,
            NonZeroUsize::new(4096).unwrap(),
            |_| None,
        )
        .unwrap()
    };
    let cold = cached(&resolved);
    let first = |text: &str| {
        text.lines()
            .next()
            .unwrap()
            .split('\t')
            .next()
            .unwrap()
            .to_owned()
    };
    assert_eq!(
        first(
            &resolved
                .plan(cold.entries, "Sandbox orchard")
                .lexical_text()
        ),
        format!("id={}", shared_id.as_str())
    );
    assert_eq!(cold.missing.len(), 4);
    for piece in cold.missing {
        let vector = if piece.key().skill_id == shared_id.as_str() {
            [1.0, 0.0]
        } else {
            [0.0, 1.0]
        };
        assert!(piece.save_if_current(&fixture.store, &vector).unwrap());
    }
    let query = "How do I locate the seedlings?";
    let resolved = knowhow::ResolvedSearch::new(&full, &installed, query, Vec::new());
    let warm = cached(&resolved);
    assert!(warm.missing.is_empty());
    let plan = resolved.plan(warm.entries, query);
    let rank = rank(&plan, query, &warm.vectors, &provider);
    tokio::pin!(rank);
    assert!(poll!(rank.as_mut()).is_pending());
    calls.try_recv().unwrap().embedded(query);
    assert_eq!(
        first(&rank.await.render()),
        format!("id={}", shared_id.as_str())
    );
    let Lookup::Visible(row) = full.lookup(shared_id.as_str()) else {
        panic!("shared owner missing")
    };
    assert!(knowhow::read_resolved_file(row)
        .unwrap()
        .ends_with("Shared body."));

    choices
        .skills
        .insert(project_id.as_str().into(), Delivery::Off);
    choices
        .skills
        .insert(shared_id.as_str().into(), Delivery::Pinned);
    fs::remove_file(&shared_entry).unwrap();
    fs::create_dir(&shared_entry).unwrap();
    let partial = discover(&project, &shared, choices.clone());
    let resolved = knowhow::ResolvedSearch::new(&partial, &installed, query, Vec::new());
    assert!(cached(&resolved).entries.is_empty());
    assert!(matches!(
        partial.lookup(shared_id.as_str()),
        Lookup::SourceUnavailable
    ));
    assert!(matches!(partial.lookup(project_id.as_str()), Lookup::Off));
    assert!(
        knowhow::ResolvedSearch::unknown(&partial, &installed, "overlap-")
            .ends_with("no near matches")
    );

    fs::remove_dir(&shared_entry).unwrap();
    fs::write(&shared_entry, entry).unwrap();
    let recovered = discover(&project, &shared, choices);
    assert_eq!(
        recovered.row(shared_id.as_str()).unwrap().view.effective,
        Some(Delivery::Pinned)
    );
    let resolved = knowhow::ResolvedSearch::new(&recovered, &installed, query, Vec::new());
    let warm = cached(&resolved);
    assert_eq!(warm.entries.len(), 1);
    assert_eq!(warm.vectors.len(), 2);
    assert!(warm.missing.is_empty());
    let both = discover(&project, &shared, StoredChoices::default());
    assert_eq!(
        cached(&knowhow::ResolvedSearch::new(
            &both,
            &installed,
            query,
            Vec::new()
        ))
        .vectors
        .len(),
        4
    );
}
