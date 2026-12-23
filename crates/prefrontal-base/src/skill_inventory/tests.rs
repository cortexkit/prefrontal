use super::*;

const GH: &str = "github:cortexkit/skills#spec-campaigns";
const PACKAGE: &str = "@cortexkit/spec-campaigns";

fn fixture() -> InventoryInputs {
    InventoryInputs {
        residence: "synthetic-residence-1".into(),
        files: Vec::new(),
        packages: Vec::new(),
        plugins: PluginListing::Accepted {
            revision: "plugin-1".into(),
            skills: Vec::new(),
            partial: false,
        },
        guide_keys: Vec::new(),
        persona: Vec::new(),
        choices: StoredChoices::default(),
        unavailable_sources: BTreeSet::new(),
    }
}

fn project(checkout: &str, slug: &str) -> FileSkill {
    FileSkill {
        scope: FileScope::Project {
            checkout: checkout.into(),
        },
        relative_folder: Path::new(".agents/skills").join(slug),
        metadata: SkillMetadata::default(),
        marker: MarkerVerdict::Unmarked,
    }
}

fn shared(root: &str, slug: &str) -> FileSkill {
    FileSkill {
        scope: FileScope::Shared { root: root.into() },
        relative_folder: slug.into(),
        metadata: SkillMetadata::default(),
        marker: MarkerVerdict::Unmarked,
    }
}

fn github(reference: &str, slug: &str) -> FileSkill {
    let mut file = shared("/private/home/.agents/skills", slug);
    file.marker = MarkerVerdict::Verified {
        reference: GithubReference::new(reference).unwrap(),
        commit: "a".repeat(40),
        content_sha256: "b".repeat(64),
        display: VerifiedDisplay::default(),
    };
    file
}

fn github_pin(package: &str, reference: &str) -> PackagePin {
    PackagePin::Github {
        package: package.into(),
        reference: GithubReference::new(reference).unwrap(),
    }
}

fn installed(package: &str) -> PackagePin {
    PackagePin::Member {
        member: PackageMember {
            package: package.into(),
            member_key: "main".into(),
        },
        installation: PackageInstallation::Installed {
            revision: PackageRevision {
                version: "1.0.0".into(),
                manifest_sha256: "c".repeat(64),
                archive_sha256: "d".repeat(64),
            },
            metadata: SkillMetadata::default(),
            display: VerifiedDisplay::default(),
        },
    }
}

fn plugin(id: &str, name: &str, package: &str, guide: bool) -> PluginSkill {
    PluginSkill {
        producer_id: id.into(),
        name: name.into(),
        package: package.into(),
        plugin_title: "Verified plugin".into(),
        title: None,
        description: "Plugin description".into(),
        guide,
    }
}

fn policy(
    spelling: &str,
    tier: PersonaTier,
    need: PersonaNeed,
    default_delivery: SkillDelivery,
) -> PersonaEntry {
    PersonaEntry {
        tier,
        skill: PersonaSkill {
            skill: spelling.into(),
            need,
            default_delivery,
        },
    }
}

fn visible<'a>(inventory: &'a Inventory, alias: &str) -> &'a SkillRow {
    match inventory.lookup(alias) {
        Lookup::Visible(row) => row,
        other => panic!("expected a visible row for {alias}, got {other:?}"),
    }
}

#[test]
fn github_pin_coalesces_only_with_verified_marker() {
    let snapshot = |marker: bool| {
        let mut inputs = fixture();
        let mut bundle = github(GH, "spec-campaigns");
        if !marker {
            bundle.marker = MarkerVerdict::Unverified;
        }
        inputs.files = vec![bundle];
        inputs.packages = vec![github_pin(PACKAGE, GH)];
        inputs
    };
    let matched = resolve(snapshot(true));
    let id = visible(&matched, GH).view.id.clone();
    assert_eq!(matched.rows().count(), 1);
    for alias in [PACKAGE, "spec-campaigns", id.as_str()] {
        assert_eq!(visible(&matched, alias).view.id, id);
    }
    assert!(matches!(
        matched.lookup("cortexkit--spec-campaigns"),
        Lookup::NotFound
    ));
    assert_eq!(matched.revision.len(), 64);

    let mut stale_inputs = snapshot(false);
    stale_inputs
        .choices
        .skills
        .insert(id.0.clone(), Delivery::Pinned);
    stale_inputs
        .choices
        .skills
        .insert(PACKAGE.into(), Delivery::Off);
    let stale = resolve(stale_inputs);
    assert_eq!(stale.rows().count(), 2);
    let row = stale.row(id.as_str()).unwrap();
    assert_eq!(row.view.reason_code, Some(ReasonCode::NotInstalled));
    assert_eq!(row.view.saved_override, Some(Delivery::Pinned));
    assert_eq!(row.view.effective, None);
    assert!(row.view.allowed.is_empty());
    assert!(row.bound_legacy_choices.is_empty());
    assert!(stale
        .verified_legacy_row(&LegacyKey::Skill(PACKAGE.into()))
        .is_none());
    for alias in [PACKAGE, GH, id.as_str()] {
        assert!(matches!(stale.lookup(alias), Lookup::SourceUnavailable));
    }
    let unmarked = visible(&stale, "spec-campaigns");
    assert_ne!(unmarked.view.id, id);
    assert_eq!(unmarked.view.saved_override, None);
    assert_eq!(unmarked.view.effective, Some(Delivery::Search));
}

#[test]
fn a_persona_skill_whose_folder_is_missing_is_listed_as_not_installed() {
    let persona = |name: &str| PersonaEntry {
        tier: PersonaTier::SkillSettings,
        skill: PersonaSkill {
            skill: name.into(),
            need: PersonaNeed::Mandatory,
            default_delivery: SkillDelivery::Pinned,
        },
    };
    let with_folders = |names: &[&str]| {
        let mut inputs = fixture();
        inputs.persona = vec![persona("release-notes"), persona("write-letters")];
        inputs.files = names
            .iter()
            .map(|name| shared("/private/home/.agents/skills", name))
            .collect();
        resolve(inputs)
    };
    let inventory = with_folders(&["write-letters"]);
    assert_eq!(inventory.rows().count(), 2);
    let missing = inventory
        .rows()
        .find(|row| row.view.title == "Release notes")
        .unwrap();
    assert_eq!(missing.view.reason_code, Some(ReasonCode::NotInstalled));
    assert_eq!(missing.view.effective, None);
    assert!(missing.view.allowed.is_empty());
    assert_eq!(inventory.reference_for(missing), "release-notes");
    assert!(matches!(
        inventory.lookup("release-notes"),
        Lookup::NotFound
    ));

    // The folder itself replaces the row once it is there.
    let installed = with_folders(&["write-letters", "release-notes"]);
    assert_eq!(installed.rows().count(), 2);
    assert_eq!(
        visible(&installed, "release-notes").view.effective,
        Some(Delivery::Pinned)
    );
}

#[test]
fn verified_title_then_readable_title_then_sentence_case_short_name() {
    let snapshot = |publisher_title, readable_title, verified| {
        let mut inputs = fixture();
        let mut file = github(GH, "spec-campaigns");
        file.metadata.readable_title = readable_title;
        if verified {
            let MarkerVerdict::Verified { display, .. } = &mut file.marker else {
                panic!()
            };
            *display = VerifiedDisplay {
                title: publisher_title,
                publisher: Some("Verified publisher".into()),
            };
        } else {
            // A lock-only file enters as unmarked; lock display provenance is
            // not a verified marker and supplies neither identity nor publisher.
            file.marker = MarkerVerdict::Unmarked;
        }
        inputs.files = vec![file];
        resolve(inputs)
    };
    let titled = snapshot(
        Some("Publisher's display".into()),
        Some("Frontmatter title".into()),
        true,
    );
    let id = visible(&titled, "spec-campaigns").view.id.clone();
    for (inventory, expected) in [
        (titled, "Publisher's display"),
        (
            snapshot(None, Some("Frontmatter title".into()), true),
            "Frontmatter title",
        ),
        (snapshot(None, None, true), "Spec campaigns"),
        (
            snapshot(Some("spec-campaigns".into()), None, true),
            "spec-campaigns",
        ),
        (
            snapshot(Some(GH.into()), Some(PACKAGE.into()), true),
            "Spec campaigns",
        ),
    ] {
        let row = visible(&inventory, "spec-campaigns");
        assert_eq!(row.view.id, id);
        assert_eq!(row.view.title, expected);
        assert_eq!(inventory.reference_for(row), "spec-campaigns");
    }
    let lock_only = snapshot(
        Some("Not verified".into()),
        Some("Frontmatter title".into()),
        false,
    );
    let row = visible(&lock_only, "spec-campaigns");
    assert_eq!(row.view.title, "Frontmatter title");
    assert!(matches!(
        row.view.source,
        Source::Shared {
            reference: None,
            publisher: None,
            ..
        }
    ));
}

#[test]
fn parsed_file_metadata_humanizes_machine_names_without_rewriting_readable_titles() {
    for (slug, frontmatter, expected) in [
        (
            "spec-campaigns",
            "name: spec-campaigns\ntitle: Spec campaigns",
            "Spec campaigns",
        ),
        ("work-tool", "name: work-tool", "Work tool"),
        (
            "design-taste-frontend",
            "name: design-taste-frontend",
            "Design taste frontend",
        ),
        ("runbook", "title: CI/CD runbook", "CI/CD runbook"),
        ("API_V2", "name: API_V2", "API_V2"),
    ] {
        let root = Path::new("/private/home/.agents/skills");
        let skill = crate::knowhow::parse_skill(
            slug,
            "shared",
            &format!(
                "---\n{frontmatter}\ndescription: Synthetic description\n---\nSynthetic body\n"
            ),
            root.join(slug),
        )
        .unwrap();
        let mut file = shared(root.to_str().unwrap(), slug);
        file.metadata = SkillMetadata {
            readable_title: Some(skill.title),
            description: skill.oneliner,
        };
        let mut inputs = fixture();
        inputs.files = vec![file];
        let inventory = resolve(inputs);
        let row = visible(&inventory, slug);
        assert_eq!(row.view.title, expected, "title for {slug}");
        assert_eq!(inventory.reference_for(row), slug);
    }
}

#[test]
fn bare_off_masks_each_file_until_that_source_has_a_canonical_choice() {
    let snapshot = |choice: Option<(&RowId, Delivery)>, mandatory| {
        let mut inputs = fixture();
        inputs.files = vec![
            project("/private/main", "writers"),
            shared("/private/shared", "writers"),
        ];
        inputs
            .choices
            .skills
            .insert("writers".into(), Delivery::Off);
        if let Some((id, delivery)) = choice {
            inputs.choices.skills.insert(id.0.clone(), delivery);
        }
        if mandatory {
            inputs.persona.push(policy(
                "writers",
                PersonaTier::Inherited,
                PersonaNeed::Mandatory,
                SkillDelivery::Pinned,
            ));
        }
        resolve(inputs)
    };
    let suppressed = snapshot(None, false);
    let project_id = suppressed.alias_owner("writers").unwrap().view.id.clone();
    let shared_id = suppressed
        .rows()
        .find(|row| row.view.id != project_id)
        .unwrap()
        .view
        .id
        .clone();
    assert!(matches!(suppressed.lookup("writers"), Lookup::Off));
    for id in [&project_id, &shared_id] {
        let row = suppressed.row(id.as_str()).unwrap();
        assert_eq!(row.view.saved_override, None);
        assert_eq!(row.view.effective, Some(Delivery::Off));
        assert_eq!(
            row.view.allowed,
            [Delivery::Off, Delivery::Search, Delivery::Pinned]
        );
        assert_eq!(row.view.reason_code, Some(ReasonCode::ConflictingChoices));
        assert!(row.bound_legacy_choices.is_empty());
        assert!(matches!(suppressed.lookup(id.as_str()), Lookup::Off));
    }
    let one_choice = snapshot(Some((&shared_id, Delivery::Search)), false);
    assert_eq!(
        visible(&one_choice, shared_id.as_str()).view.saved_override,
        Some(Delivery::Search)
    );
    assert!(matches!(
        one_choice.lookup(project_id.as_str()),
        Lookup::Off
    ));
    assert_eq!(
        one_choice.reference_for(one_choice.row(shared_id.as_str()).unwrap()),
        shared_id.as_str()
    );
    let reset = snapshot(None, false);
    assert!(matches!(reset.lookup(shared_id.as_str()), Lookup::Off));
    let mandatory = snapshot(None, true);
    assert_eq!(
        visible(&mandatory, "writers").view.effective,
        Some(Delivery::Pinned)
    );
    assert!(matches!(mandatory.lookup(shared_id.as_str()), Lookup::Off));

    let mut moved = fixture();
    moved.residence = "new residence".into();
    moved.files = vec![shared("/different/root", "writers")];
    moved.choices.skills.insert("writers".into(), Delivery::Off);
    moved.choices.skills.insert(shared_id.0, Delivery::Search);
    let moved = resolve(moved);
    assert!(matches!(moved.lookup("writers"), Lookup::Off));
    assert_eq!(
        moved.alias_owner("writers").unwrap().view.saved_override,
        None
    );
}

#[test]
fn bare_search_and_pin_do_not_follow_a_file_to_a_package_alias() {
    for delivery in [Delivery::Search, Delivery::Pinned, Delivery::Off] {
        let mut before = fixture();
        before.files = vec![project("/private/main", "cortexkit--writers")];
        before
            .choices
            .skills
            .insert("cortexkit--writers".into(), delivery);
        let before = resolve(before);
        let file = before.alias_owner("cortexkit--writers").unwrap();
        assert_eq!(file.view.saved_override, None);
        assert_eq!(
            file.view.effective,
            Some(if delivery == Delivery::Off {
                Delivery::Off
            } else {
                Delivery::Search
            })
        );
        assert!(file.bound_legacy_choices.is_empty());

        let mut after = fixture();
        after.packages = vec![installed("@cortexkit/writers")];
        after
            .choices
            .skills
            .insert("cortexkit--writers".into(), delivery);
        after.choices.skills.insert("writers".into(), delivery);
        let after = resolve(after);
        let row = visible(&after, "cortexkit--writers");
        assert_eq!(row.view.saved_override, None);
        assert_eq!(row.view.effective, Some(Delivery::Search));
        assert!(row.bound_legacy_choices.is_empty());
        assert!(after
            .verified_legacy_row(&LegacyKey::Skill("cortexkit--writers".into()))
            .is_none());
        assert_eq!(visible(&after, "writers").view.id, row.view.id);
    }
}

#[test]
fn verified_choices_report_disagreement_without_retargeting_a_file() {
    let snapshot = |github_choice, package_choice, canonical, mandatory| {
        let mut inputs = fixture();
        inputs.files = vec![
            project("/private/main", "spec-campaigns"),
            github(GH, "spec-campaigns"),
        ];
        inputs.packages = vec![github_pin(PACKAGE, GH)];
        inputs.choices.skills.insert(GH.into(), github_choice);
        inputs.choices.skills.insert(PACKAGE.into(), package_choice);
        if let Some(canonical) = canonical {
            inputs
                .choices
                .skills
                .insert(github_id(&GithubReference::new(GH).unwrap()).0, canonical);
        }
        if mandatory {
            inputs.persona.push(policy(
                GH,
                PersonaTier::SkillSettings,
                PersonaNeed::Mandatory,
                SkillDelivery::Pinned,
            ));
        }
        resolve(inputs)
    };
    for (git, pkg, canonical, mandatory, expected, effective) in [
        (
            Delivery::Off,
            Delivery::Pinned,
            Some(Delivery::Search),
            false,
            Delivery::Off,
            Delivery::Off,
        ),
        (
            Delivery::Off,
            Delivery::Pinned,
            None,
            true,
            Delivery::Off,
            Delivery::Pinned,
        ),
        (
            Delivery::Pinned,
            Delivery::Search,
            None,
            false,
            Delivery::Search,
            Delivery::Search,
        ),
        (
            Delivery::Pinned,
            Delivery::Search,
            Some(Delivery::Pinned),
            false,
            Delivery::Pinned,
            Delivery::Pinned,
        ),
    ] {
        let inventory = snapshot(git, pkg, canonical, mandatory);
        let row = inventory.alias_owner(GH).unwrap();
        assert_eq!(row.view.reason_code, Some(ReasonCode::ConflictingChoices));
        assert_eq!(row.view.saved_override, Some(expected));
        assert_eq!(row.view.effective, Some(effective));
        assert_eq!(row.canonical_override, canonical);
        assert_eq!(
            row.bound_legacy_choices,
            [
                LegacyKey::Skill(PACKAGE.into()),
                LegacyKey::Skill(GH.into())
            ]
        );
        assert_eq!(
            inventory
                .verified_legacy_row(&LegacyKey::Skill(PACKAGE.into()))
                .unwrap()
                .view
                .id,
            row.view.id
        );
        let control = visible(&inventory, "spec-campaigns");
        assert_ne!(control.view.id, row.view.id);
        assert_eq!(control.view.saved_override, None);
    }
}

#[test]
fn persona_combines_aliases_by_tier_need_and_delivery_not_input_order() {
    let project_skill = policy(
        "spec-campaigns",
        PersonaTier::Inherited,
        PersonaNeed::Mandatory,
        SkillDelivery::Pinned,
    );
    let github_policy = policy(
        GH,
        PersonaTier::SkillSettings,
        PersonaNeed::Recommended,
        SkillDelivery::Pinned,
    );
    let manifest = policy(
        PACKAGE,
        PersonaTier::Inherited,
        PersonaNeed::Mandatory,
        SkillDelivery::Search,
    );
    let catalog = policy(
        PACKAGE,
        PersonaTier::CatalogPin,
        PersonaNeed::Recommended,
        SkillDelivery::Search,
    );
    let settings = policy(
        PACKAGE,
        PersonaTier::SkillSettings,
        PersonaNeed::Mandatory,
        SkillDelivery::Pinned,
    );
    let mandatory_search = policy(
        GH,
        PersonaTier::SkillSettings,
        PersonaNeed::Mandatory,
        SkillDelivery::Search,
    );
    let snapshot = |persona: Vec<PersonaEntry>| {
        let mut inputs = fixture();
        inputs.files = vec![
            project("/private/main", "spec-campaigns"),
            github(GH, "spec-campaigns"),
            shared("/private/legacy", "spec-campaigns"),
        ];
        inputs.packages = vec![github_pin(PACKAGE, GH)];
        inputs.persona = persona;
        resolve(inputs)
    };
    let explicit_beats_inherited = snapshot(vec![
        manifest.clone(),
        catalog.clone(),
        github_policy.clone(),
    ]);
    let row = visible(&explicit_beats_inherited, GH);
    assert_eq!(row.view.persona_need, Some(PersonaNeed::Recommended));
    assert_eq!(row.view.default, SkillDelivery::Pinned);
    assert_eq!(row.view.effective, Some(Delivery::Pinned));
    assert!(row.explicit_in_persona);
    assert!(row.pin_in_prompt());

    let inherited_beats_catalog = snapshot(vec![catalog.clone(), manifest.clone()]);
    let row = visible(&inherited_beats_catalog, GH);
    assert!(row.mandatory());
    assert_eq!(row.view.default, SkillDelivery::Search);
    assert_eq!(row.view.effective, Some(Delivery::Pinned));
    assert!(!row.explicit_in_persona);
    assert!(!row.pin_in_prompt());

    let policies = vec![
        project_skill,
        github_policy,
        manifest,
        catalog,
        settings,
        mandatory_search,
    ];
    for entries in [policies.clone(), policies.into_iter().rev().collect()] {
        let inventory = snapshot(entries);
        let row = visible(&inventory, GH);
        assert!(row.mandatory());
        assert_eq!(row.view.default, SkillDelivery::Search);
        assert!(row.explicit_in_persona);
        let project_row = visible(&inventory, "spec-campaigns");
        assert!(project_row.mandatory());
        assert!(!project_row.pin_in_prompt());
        let shadowed_legacy = inventory
            .rows()
            .find(|row| {
                matches!(
                    row.view.source,
                    Source::Shared {
                        reference: None,
                        ..
                    }
                )
            })
            .unwrap();
        assert_eq!(shadowed_legacy.view.persona_need, None);
        assert_eq!(shadowed_legacy.view.effective, Some(Delivery::Search));
        assert_eq!(inventory.reference_for(row), row.view.id.as_str());
    }
}

#[test]
fn catalog_budget_ranks_mandatory_explicit_inherited_and_leaves_other_pins_alone() {
    let names: Vec<_> = (0..PIN_LIMIT - 2)
        .map(|index| format!("@vendor/p{index:03}"))
        .collect();
    let inherited = "@vendor/inherited";
    let github_package = "@vendor/coalesced";
    let mandatory_first = "@vendor/z-first";
    let mandatory_second = "@vendor/a-second";
    let standalone_github = "github:cortexkit/skills#standalone";
    let snapshot = |release| {
        let mut inputs = fixture();
        inputs.packages = [mandatory_first, mandatory_second, inherited]
            .into_iter()
            .map(installed)
            .collect();
        inputs
            .packages
            .extend(names.iter().rev().map(|name| installed(name)));
        inputs.packages.push(github_pin(github_package, GH));
        inputs.files = vec![
            project("/private/main", "local"),
            github(GH, "spec-campaigns"),
            github(standalone_github, "standalone"),
        ];
        inputs.plugins = PluginListing::Accepted {
            revision: "plugin-1".into(),
            skills: vec![plugin("stable-member", "local", "@vendor/plugin", false)],
            partial: false,
        };
        for &name in &[mandatory_first, mandatory_second] {
            inputs.persona.push(policy(
                name,
                PersonaTier::SkillSettings,
                PersonaNeed::Mandatory,
                SkillDelivery::Pinned,
            ));
        }
        for alias in [inherited, "local", standalone_github] {
            inputs.persona.push(policy(
                alias,
                PersonaTier::Inherited,
                PersonaNeed::Recommended,
                SkillDelivery::Pinned,
            ));
        }
        for name in names
            .iter()
            .skip(release)
            .map(String::as_str)
            .chain([github_package])
        {
            inputs
                .choices
                .skills
                .insert(name.to_owned(), Delivery::Pinned);
        }
        inputs
            .choices
            .skills
            .insert(row_id("plugin", &"stable-member").0, Delivery::Pinned);
        resolve(inputs)
    };
    let full = snapshot(0);
    let pins: Vec<_> = full
        .catalog_pins()
        .map(|row| row.catalog_package.as_deref().unwrap())
        .collect();
    assert_eq!(pins.len(), PIN_LIMIT);
    assert_eq!(
        pins[..4],
        [mandatory_first, mandatory_second, github_package, &names[0]]
    );
    assert_eq!(pins.last().copied(), Some(names[names.len() - 2].as_str()));
    let overflow = visible(&full, names.last().unwrap());
    assert_eq!(overflow.view.saved_override, Some(Delivery::Pinned));
    assert_eq!(overflow.view.effective, Some(Delivery::Search));
    assert_eq!(overflow.view.reason_code, Some(ReasonCode::PinLimit));
    assert_eq!(overflow.view.allowed, [Delivery::Off, Delivery::Search]);
    let inherited_overflow = visible(&full, inherited);
    assert_eq!(inherited_overflow.view.saved_override, None);
    assert_eq!(inherited_overflow.view.effective, Some(Delivery::Search));
    assert_eq!(
        inherited_overflow.view.reason_code,
        Some(ReasonCode::PinLimit)
    );
    for key in [
        "local",
        standalone_github,
        row_id("plugin", &"stable-member").as_str(),
    ] {
        assert!(visible(&full, key).pin_in_prompt());
    }
    let released = snapshot(2);
    for key in [inherited, names.last().unwrap()] {
        let row = visible(&released, key);
        assert!(row.pin_in_prompt());
        assert_eq!(row.view.reason_code, None);
    }
    assert_eq!(visible(&released, inherited).view.saved_override, None);
}

#[test]
fn reserved_guide_keys_never_fall_back_to_files_or_bind_non_guides() {
    let snapshot = |listing: PluginListing| {
        let mut inputs = fixture();
        inputs.guide_keys = vec![GuideKey {
            package: "@vendor/plugin".into(),
            tag: "vendor".into(),
        }];
        inputs.plugins = listing;
        inputs.files = vec![
            project("/private/main", "tool-plugin-vendor"),
            project("/private/main", "tool-plugin-never-mapped"),
            project("/private/main", "opaque-guide"),
        ];
        inputs
            .choices
            .plugin_guides
            .insert("@vendor/plugin".into(), Delivery::Pinned);
        resolve(inputs)
    };
    let accepted = |skills| PluginListing::Accepted {
        revision: "plugin-1".into(),
        skills,
        partial: false,
    };
    let guide = plugin("opaque-guide", "overlap-name", "@vendor/plugin", true);
    let member = plugin("opaque-member", "overlap-name", "@vendor/plugin", false);
    let inventory = snapshot(accepted(vec![guide.clone(), member.clone()]));
    let row = visible(&inventory, "tool-plugin-vendor");
    assert_eq!(row.guide_key.as_deref(), Some("tool-plugin-vendor"));
    assert_eq!(row.view.saved_override, Some(Delivery::Pinned));
    assert_eq!(
        row.bound_legacy_choices,
        [LegacyKey::PluginGuide("@vendor/plugin".into())]
    );
    assert!(matches!(
        visible(&inventory, "opaque-guide").view.source,
        Source::Project { .. }
    ));
    assert!(matches!(inventory.lookup("overlap-name"), Lookup::NotFound));
    let non_guide = inventory.rows().find(|row| matches!(&row.location, Some(Location::Plugin { producer_id, guide: false }) if producer_id == "opaque-member")).unwrap();
    assert_ne!(row.view.id, non_guide.view.id);
    assert_eq!(non_guide.view.saved_override, None);
    assert!(non_guide.bound_legacy_choices.is_empty());

    for listing in [
        PluginListing::Unavailable,
        accepted(vec![member]),
        accepted(vec![
            guide,
            plugin("second-guide", "second", "@vendor/plugin", true),
        ]),
    ] {
        let inventory = snapshot(listing);
        assert!(matches!(
            inventory.lookup("tool-plugin-vendor"),
            Lookup::SourceUnavailable
        ));
        assert!(inventory
            .verified_legacy_row(&LegacyKey::PluginGuide("@vendor/plugin".into()))
            .is_none());
        let colliding_file = inventory
            .rows()
            .find(|row| row.file_alias.as_deref() == Some("tool-plugin-vendor"))
            .unwrap();
        assert_eq!(
            visible(&inventory, colliding_file.view.id.as_str()).view.id,
            colliding_file.view.id
        );
        assert_eq!(
            inventory.reference_for(colliding_file),
            colliding_file.view.id.as_str()
        );
        assert!(matches!(
            visible(&inventory, "tool-plugin-never-mapped").view.source,
            Source::Project { .. }
        ));
    }
}

#[test]
fn revoked_legacy_guide_key_does_not_open_a_colliding_file() {
    let mut inputs = fixture();
    let key = "tool-plugin-cortexkit-notion-v1";
    inputs.files = vec![
        project("/private/main", key),
        project("/private/main", "tool-plugin-never-mapped"),
        project("/private/main", "producer-notion-guide"),
    ];
    let inventory = resolve(inputs);
    assert!(matches!(inventory.lookup(key), Lookup::SourceUnavailable));
    let file = inventory
        .rows()
        .find(|row| row.file_alias.as_deref() == Some(key))
        .unwrap();
    assert_eq!(inventory.reference_for(file), file.view.id.as_str());
    assert_eq!(
        visible(&inventory, file.view.id.as_str()).view.id,
        file.view.id
    );
    for bare in ["tool-plugin-never-mapped", "producer-notion-guide"] {
        assert!(matches!(
            visible(&inventory, bare).view.source,
            Source::Project { .. }
        ));
    }
}

#[test]
fn location_identity_survives_only_for_the_same_admitted_origin() {
    let snapshot = |residence: &str,
                    project_root: &str,
                    shared_root: &str,
                    choices,
                    plugin_online,
                    installed_package: bool| {
        let mut inputs = fixture();
        inputs.residence = residence.into();
        inputs.files = vec![
            project(project_root, "same"),
            shared(shared_root, "same"),
            project(project_root, "Same"),
            github(GH, "spec-campaigns"),
        ];
        let mut package = installed(PACKAGE);
        if !installed_package {
            let PackagePin::Member { installation, .. } = &mut package else {
                panic!()
            };
            *installation = PackageInstallation::Unavailable;
        }
        inputs.packages = vec![package];
        inputs.plugins = if plugin_online {
            PluginListing::Accepted {
                revision: format!("{residence}-listing"),
                skills: vec![plugin(
                    "producer-id-private",
                    "same",
                    "@vendor/private",
                    false,
                )],
                partial: false,
            }
        } else {
            PluginListing::Unavailable
        };
        inputs.choices = choices;
        resolve(inputs)
    };
    let first = snapshot(
        "residence",
        "/secret/main",
        "/secret/shared",
        StoredChoices::default(),
        true,
        true,
    );
    let project_row = visible(&first, "same");
    let shared_row = first
        .rows()
        .find(|row| {
            matches!(
                row.view.source,
                Source::Shared {
                    reference: None,
                    ..
                }
            )
        })
        .unwrap();
    assert_ne!(project_row.view.id, shared_row.view.id);
    assert_ne!(project_row.view.id, visible(&first, "Same").view.id);
    assert_eq!(first.reference_for(shared_row), shared_row.view.id.as_str());
    let plugin_row = first
        .rows()
        .find(|row| matches!(row.location, Some(Location::Plugin { .. })))
        .unwrap();
    assert!(!is_row_id_key("same"));
    for row in first.rows() {
        let id = row.view.id.as_str();
        let suffix = id.strip_prefix("skill/v1/").unwrap();
        assert_eq!(suffix.len(), 64);
        assert!(suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(Path::new(id).components().count() > 1);
        assert!(!id.contains("secret"));
        assert!(!id.contains("producer-id-private"));
    }
    let saved = StoredChoices {
        skills: first
            .rows()
            .map(|row| (row.view.id.0.clone(), Delivery::Off))
            .collect(),
        plugin_guides: BTreeMap::new(),
    };
    let recloned = snapshot(
        "residence",
        "/secret/reclone",
        "/secret/another-shared",
        saved.clone(),
        false,
        true,
    );
    assert!(matches!(
        recloned.lookup(project_row.view.id.as_str()),
        Lookup::SourceUnavailable
    ));
    assert!(matches!(
        recloned.lookup(shared_row.view.id.as_str()),
        Lookup::SourceUnavailable
    ));
    assert_eq!(visible(&recloned, "same").view.saved_override, None);
    let moved = snapshot(
        "different-residence",
        "/secret/main",
        "/secret/shared",
        saved.clone(),
        false,
        false,
    );
    assert_ne!(visible(&moved, "same").view.id, project_row.view.id);
    assert!(matches!(moved.lookup(GH), Lookup::Off));
    assert!(matches!(moved.lookup(PACKAGE), Lookup::SourceUnavailable));
    let unavailable_package = moved
        .row(visible(&first, PACKAGE).view.id.as_str())
        .unwrap();
    assert_eq!(unavailable_package.view.saved_override, Some(Delivery::Off));
    assert_eq!(unavailable_package.view.effective, None);
    assert_eq!(
        unavailable_package.view.reason_code,
        Some(ReasonCode::SourceUnavailable)
    );
    assert!(moved
        .unavailable_sources
        .contains(&UnavailableSource::new(SourceKind::PluginPackage)));
    assert!(moved.row(plugin_row.view.id.as_str()).is_none());
    assert!(matches!(
        moved.lookup(plugin_row.view.id.as_str()),
        Lookup::SourceUnavailable
    ));
    let restored = snapshot(
        "different-residence",
        "/secret/main",
        "/secret/shared",
        saved,
        true,
        true,
    );
    assert!(matches!(
        restored.lookup(plugin_row.view.id.as_str()),
        Lookup::Off
    ));
    assert!(matches!(restored.lookup(PACKAGE), Lookup::Off));
}

#[test]
fn package_precedence_and_qualified_file_identity_survive_off() {
    let mut inputs = fixture();
    inputs.files = vec![
        project("/private/main", "writers"),
        project("/private/main", "cortexkit--writers"),
    ];
    inputs.packages = vec![installed("@cortexkit/writers")];
    inputs
        .choices
        .skills
        .insert("@cortexkit/writers".into(), Delivery::Off);
    let inventory = resolve(inputs);
    let row = inventory.alias_owner("@cortexkit/writers").unwrap();
    for key in [
        "@cortexkit/writers",
        "cortexkit--writers",
        "writers",
        row.view.id.as_str(),
    ] {
        assert_eq!(inventory.alias_owner(key).unwrap().view.id, row.view.id);
        assert!(matches!(inventory.lookup(key), Lookup::Off));
    }
    assert_eq!(inventory.reference_for(row), "cortexkit--writers");
    for file in inventory.rows().filter(|row| row.file_alias.is_some()) {
        assert_eq!(file.view.saved_override, None);
        assert_eq!(inventory.reference_for(file), file.view.id.as_str());
        assert!(matches!(
            inventory.lookup(file.view.id.as_str()),
            Lookup::Visible(_)
        ));
    }
    assert!(matches!(
        inventory.lookup("skill/v1/missing"),
        Lookup::SourceUnavailable
    ));
}

#[test]
fn ambiguous_sources_do_not_publish_aliases_and_partial_sources_keep_known_rows() {
    let mut inputs = fixture();
    inputs.files = vec![
        project("/private/main", "known"),
        github(GH, "first"),
        github(GH, "second"),
    ];
    inputs.packages = vec![github_pin(PACKAGE, GH)];
    inputs.plugins = PluginListing::Accepted {
        revision: "ambiguous".into(),
        skills: vec![
            plugin("duplicate-id", "one", "@vendor/first", false),
            plugin("duplicate-id", "two", "@vendor/second", false),
        ],
        partial: false,
    };
    let inventory = resolve(inputs);
    assert!(matches!(inventory.lookup(GH), Lookup::SourceUnavailable));
    assert!(matches!(
        inventory.lookup(PACKAGE),
        Lookup::SourceUnavailable
    ));
    assert_eq!(inventory.plugin_revision, None);
    assert_eq!(inventory.rows().count(), 2);
    assert!(inventory
        .unavailable_sources
        .contains(&UnavailableSource::new(SourceKind::Shared)));
    assert!(inventory
        .unavailable_sources
        .contains(&UnavailableSource::new(SourceKind::PluginPackage)));
    assert_eq!(
        visible(&inventory, "known").view.effective,
        Some(Delivery::Search)
    );

    let mut partial = fixture();
    partial.files = vec![project("/private/main", "known")];
    partial
        .unavailable_sources
        .insert(UnavailableSource::new(SourceKind::Shared));
    partial.plugins = PluginListing::Accepted {
        revision: "partial".into(),
        skills: vec![plugin("accepted-id", "known", "@vendor/only", false)],
        partial: true,
    };
    let partial = resolve(partial);
    assert_eq!(partial.rows().count(), 2);
    assert_eq!(partial.unavailable_sources, inventory.unavailable_sources);
    assert_eq!(partial.plugin_revision.as_deref(), Some("partial"));
    assert_eq!(
        visible(&partial, "known").view.id,
        visible(&inventory, "known").view.id
    );
}

#[test]
fn revision_includes_only_returned_inventory_residence_and_accepted_source_revisions() {
    let snapshot = || {
        let mut inputs = fixture();
        inputs.files = vec![
            project("/private/main", "local"),
            github(GH, "spec-campaigns"),
        ];
        inputs.packages = vec![installed(PACKAGE)];
        inputs
    };
    let baseline = resolve(snapshot());
    let views = |inventory: &Inventory| {
        inventory
            .rows()
            .map(|row| row.view.clone())
            .collect::<Vec<_>>()
    };
    let mutate = |change: fn(&mut InventoryInputs)| {
        let mut altered = snapshot();
        change(&mut altered);
        resolve(altered)
    };
    for changed in [
        mutate(|inputs| {
            let PluginListing::Accepted { revision, .. } = &mut inputs.plugins else {
                panic!()
            };
            *revision = "plugin-2".into();
        }),
        mutate(|inputs| {
            let PackagePin::Member {
                installation: PackageInstallation::Installed { revision, .. },
                ..
            } = &mut inputs.packages[0]
            else {
                panic!()
            };
            revision.manifest_sha256 = "a".repeat(64);
        }),
        mutate(|inputs| {
            let PackagePin::Member {
                installation: PackageInstallation::Installed { revision, .. },
                ..
            } = &mut inputs.packages[0]
            else {
                panic!()
            };
            revision.archive_sha256 = "a".repeat(64);
        }),
        mutate(|inputs| {
            let MarkerVerdict::Verified { commit, .. } = &mut inputs.files[1].marker else {
                panic!()
            };
            *commit = "f".repeat(40);
        }),
        mutate(|inputs| {
            let MarkerVerdict::Verified { content_sha256, .. } = &mut inputs.files[1].marker else {
                panic!()
            };
            *content_sha256 = "f".repeat(64);
        }),
        mutate(|inputs| {
            inputs
                .unavailable_sources
                .insert(UnavailableSource::new(SourceKind::Shared));
        }),
    ] {
        assert_ne!(changed.revision, baseline.revision);
        assert_eq!(views(&changed), views(&baseline));
    }
    let version = mutate(|inputs| {
        let PackagePin::Member {
            installation: PackageInstallation::Installed { revision, .. },
            ..
        } = &mut inputs.packages[0]
        else {
            panic!()
        };
        revision.version = "2.0.0".into();
    });
    assert_ne!(version.revision, baseline.revision);
    assert_eq!(version.local_revision, baseline.local_revision);
    assert_eq!(
        visible(&version, PACKAGE).view.id,
        visible(&baseline, PACKAGE).view.id
    );
    let changed_name = mutate(|inputs| {
        inputs.files[0].metadata.description = "revised summary".into();
    });
    assert_ne!(changed_name.revision, baseline.revision);
    assert_ne!(changed_name.local_revision, baseline.local_revision);
    let explicit_default = mutate(|inputs| {
        inputs
            .choices
            .skills
            .insert(PACKAGE.into(), Delivery::Search);
    });
    assert_ne!(explicit_default.revision, baseline.revision);
    assert_eq!(explicit_default.local_revision, baseline.local_revision);
    let unchanged = mutate(|inputs| {
        inputs.files.reverse();
        inputs
            .choices
            .skills
            .insert("unknown".into(), Delivery::Pinned);
        inputs
            .choices
            .plugin_guides
            .insert("@vendor/revoked".into(), Delivery::Off);
    });
    assert_eq!(unchanged.revision, baseline.revision);
    assert_eq!(unchanged.local_revision, baseline.local_revision);
    let mut empty_move = fixture();
    empty_move.residence = "new residence".into();
    assert_ne!(resolve(empty_move).revision, resolve(fixture()).revision);
}

#[test]
fn linked_worktree_uses_main_checkout_identity_and_unversioned_body_is_not_revision() {
    use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};
    use std::fs;

    const CHILD: &str = "SKILL_INVENTORY_LINKED_FIXTURE";
    let Some(scratch) = std::env::var_os(CHILD).map(PathBuf::from) else {
        let scratch = ScratchDir::new("skill-inventory-linked");
        let output = fenced_command(current_test_exe().unwrap(), scratch.path())
            .args(["--exact", "skill_inventory::tests::linked_worktree_uses_main_checkout_identity_and_unversioned_body_is_not_revision"])
            .env(CHILD, scratch.path())
            .output().unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };

    let main = scratch.join("main");
    let linked = scratch.join("linked");
    let gitdir = main.join(".git/worktrees/linked");
    fs::create_dir_all(&gitdir).unwrap();
    fs::create_dir_all(&linked).unwrap();
    fs::write(gitdir.join("commondir"), "../..\n").unwrap();
    fs::write(
        linked.join(".git"),
        "gitdir: ../main/.git/worktrees/linked\n",
    )
    .unwrap();
    let folder = main.join(".agents/skills/fixture");
    fs::create_dir_all(&folder).unwrap();
    let write = |body| {
        fs::write(folder.join("SKILL.md"), format!("---\nname: fixture\ntitle: Fixture\ndescription: Fixture description\n---\n{body}\n")).unwrap()
    };
    let read = |requested: &Path| {
        let params = serde_json::json!({"directory": requested});
        let admitted = crate::knowhow::catalog_root(&params, Some(&main)).unwrap();
        assert_eq!(admitted, requested.canonicalize().unwrap());
        let skill = crate::knowhow::find_skill(Some(&admitted), "fixture").unwrap();
        assert_eq!(skill.root, folder.canonicalize().unwrap());
        let main_checkout = skill.root.ancestors().nth(3).unwrap();
        let mut inputs = fixture();
        inputs.files = vec![FileSkill {
            scope: FileScope::Project {
                checkout: main_checkout.to_owned(),
            },
            relative_folder: skill.root.strip_prefix(main_checkout).unwrap().to_owned(),
            metadata: SkillMetadata {
                readable_title: Some(skill.title),
                description: skill.oneliner,
            },
            marker: MarkerVerdict::Unmarked,
        }];
        (resolve(inputs), skill.body)
    };
    write("first body");
    let (main_read, before) = read(&main);
    let (linked_read, _) = read(&linked);
    let id = &visible(&main_read, "fixture").view.id;
    assert_eq!(&visible(&linked_read, "fixture").view.id, id);
    assert_eq!(linked_read.revision, main_read.revision);
    write("unversioned replacement body");
    let (updated, after) = read(&linked);
    assert_ne!(after, before);
    assert_eq!(updated.revision, main_read.revision);
    assert_eq!(updated.local_revision, main_read.local_revision);
}

#[test]
fn file_identity_uses_native_components_without_case_folding() {
    let row = |relative: &str| {
        let mut inputs = fixture();
        let mut file = project("/private/main", "fixture");
        file.relative_folder = relative.into();
        inputs.files = vec![file];
        resolve(inputs).rows().next().unwrap().view.id.clone()
    };
    assert_eq!(
        row(".agents/skills/fixture"),
        row(".agents//skills/./fixture")
    );
    assert_ne!(row(".agents/skills/fixture"), row(".agents/skills/Fixture"));
    assert_ne!(
        row(".agents/skills/fixture"),
        row(".cortexkit/skills/fixture")
    );
    #[cfg(windows)]
    assert_eq!(
        row(".agents/skills/fixture"),
        row(r".agents\skills\fixture")
    );
    #[cfg(unix)]
    assert_ne!(
        row(".agents/skills/fixture"),
        row(r".agents\skills\fixture")
    );
}

const TOOL: &str = "@cortexkit/skill-work-tool";
const TOOL_GH: &str = "github:cortexkit/skills#work-tool";

/// The folder of [`TOOL`] at the version [`installed`] describes.
fn placed(intact: bool) -> FileSkill {
    let mut file = shared("/private/home/.agents/skills", "work-tool");
    file.metadata = SkillMetadata {
        readable_title: Some("work-tool".into()),
        description: "From the file".into(),
    };
    file.marker = MarkerVerdict::Package {
        package: TOOL.into(),
        version: "1.0.0".into(),
        archive_sha256: "d".repeat(64),
        intact,
    };
    file
}

fn replaced() -> PackagePin {
    PackagePin::Replaced {
        reference: GithubReference::new(TOOL_GH).unwrap(),
        package: TOOL.into(),
    }
}

#[test]
fn a_placed_package_is_one_row_that_keeps_its_identity_and_choices() {
    let snapshot = |file: Option<FileSkill>, choice: Option<Delivery>| {
        let mut inputs = fixture();
        inputs.files.extend(file);
        inputs.packages = vec![installed(TOOL)];
        inputs
            .choices
            .skills
            .extend(choice.map(|choice| (TOOL.to_owned(), choice)));
        resolve(inputs)
    };
    let unplaced = snapshot(None, None);
    let id = unplaced.alias_owner(TOOL).unwrap().view.id.clone();
    let folder = snapshot(Some(placed(true)), None);
    assert_eq!(folder.rows().count(), 1);
    for alias in [
        TOOL,
        "cortexkit--skill-work-tool",
        "skill-work-tool",
        "work-tool",
        id.as_str(),
    ] {
        let row = visible(&folder, alias);
        assert_eq!(row.view.id, id, "{alias}");
        assert!(matches!(row.location, Some(Location::File { .. })));
        assert!(matches!(&row.view.source, Source::Package { package, .. } if package == TOOL));
        assert_eq!(row.view.title, "Work tool");
        assert_eq!(row.view.description, "From the file");
        assert_eq!(row.catalog_package.as_deref(), Some(TOOL));
    }
    for (choice, effective) in [
        (Delivery::Off, Delivery::Off),
        (Delivery::Search, Delivery::Search),
        (Delivery::Pinned, Delivery::Pinned),
    ] {
        let chosen = snapshot(Some(placed(true)), Some(choice));
        let row = chosen.row(id.as_str()).unwrap();
        assert_eq!(row.view.effective, Some(effective));
        assert_eq!(
            matches!(chosen.lookup("work-tool"), Lookup::Off),
            choice == Delivery::Off
        );
    }
    // A foreign folder in the way is a skill of its own, and the package is
    // still there from its archive.
    let mut foreign = placed(true);
    foreign.marker = MarkerVerdict::Unmarked;
    let foreign = snapshot(Some(foreign), None);
    assert_eq!(foreign.rows().count(), 2);
    assert!(matches!(
        visible(&foreign, TOOL).location,
        Some(Location::Package(_))
    ));
    assert_ne!(visible(&foreign, "work-tool").view.id, id);
}

#[test]
fn a_changed_or_outdated_folder_is_read_from_the_package_and_is_no_second_skill() {
    let mut outdated = placed(true);
    let MarkerVerdict::Package { archive_sha256, .. } = &mut outdated.marker else {
        unreachable!()
    };
    *archive_sha256 = "e".repeat(64);
    let local_revision = |file: Option<FileSkill>| {
        let mut inputs = fixture();
        inputs.files.extend(file);
        inputs.packages = vec![installed(TOOL)];
        resolve(inputs).local_revision
    };
    // An open page is told about a new folder or version, not about a reader
    // that couldn't check the files.
    let revision = local_revision(Some(placed(true)));
    assert_eq!(revision, local_revision(Some(placed(false))));
    assert_ne!(revision, local_revision(Some(outdated.clone())));
    assert_ne!(revision, local_revision(None));
    for file in [placed(false), outdated] {
        let mut inputs = fixture();
        inputs.files = vec![file];
        inputs.packages = vec![installed(TOOL)];
        let inventory = resolve(inputs);
        assert_eq!(inventory.rows().count(), 1);
        for alias in [TOOL, "work-tool"] {
            let row = visible(&inventory, alias);
            assert!(matches!(row.location, Some(Location::Package(_))));
        }
    }
}

#[test]
fn a_folder_of_a_package_that_is_not_offered_is_hidden_and_a_copy_by_hand_is_not() {
    let mut inputs = fixture();
    inputs.files = vec![placed(true)];
    // A choice saved while the package was offered doesn't bring it back.
    inputs.choices.skills.insert(TOOL.into(), Delivery::Pinned);
    let hidden = resolve(inputs);
    assert_eq!(hidden.rows().count(), 0);
    assert!(matches!(hidden.lookup("work-tool"), Lookup::NotFound));
    assert!(matches!(hidden.lookup(TOOL), Lookup::SourceUnavailable));

    let mut inputs = fixture();
    let mut by_hand = shared("/private/home/.cortexkit/skills", "work-tool");
    by_hand.metadata = placed(true).metadata;
    inputs.files = vec![placed(true), by_hand];
    let copy = resolve(inputs);
    assert_eq!(copy.rows().count(), 1);
    assert!(matches!(
        visible(&copy, "work-tool").view.source,
        Source::Shared {
            reference: None,
            ..
        }
    ));
}

#[test]
fn a_replaced_reference_counts_for_its_package_until_the_package_has_a_choice() {
    use Delivery::{Off, Pinned, Search};
    let by = |name: &str, need, delivery| policy(name, PersonaTier::Inherited, need, delivery);
    let snapshot = |persona: Vec<PersonaEntry>, choices: &[(&str, Delivery)]| {
        let mut inputs = fixture();
        inputs.files = vec![placed(true)];
        inputs.packages = vec![installed(TOOL), replaced()];
        inputs.persona = persona;
        inputs.choices.skills = choices
            .iter()
            .map(|(key, choice)| ((*key).to_owned(), *choice))
            .collect();
        resolve(inputs)
    };
    let listed = by(TOOL_GH, PersonaNeed::Recommended, SkillDelivery::Pinned);
    let inventory = snapshot(vec![listed.clone()], &[]);
    assert_eq!(inventory.rows().count(), 1);
    let row = visible(&inventory, TOOL);
    assert_eq!(row.view.persona_need, Some(PersonaNeed::Recommended));
    assert_eq!(row.view.effective, Some(Pinned));
    assert!(matches!(
        inventory.lookup(TOOL_GH),
        Lookup::SourceUnavailable
    ));

    // The stronger need and the stronger delivery, whichever name carries them.
    for swap in [false, true] {
        let (one, other) = if swap {
            (TOOL, TOOL_GH)
        } else {
            (TOOL_GH, TOOL)
        };
        let both = snapshot(
            vec![
                by(one, PersonaNeed::Recommended, SkillDelivery::Search),
                by(other, PersonaNeed::Optional, SkillDelivery::Pinned),
            ],
            &[],
        );
        let row = visible(&both, TOOL);
        assert_eq!(row.view.persona_need, Some(PersonaNeed::Recommended));
        assert_eq!(row.view.default, SkillDelivery::Pinned);
    }

    let reference_id = github_id(&GithubReference::new(TOOL_GH).unwrap());
    let package_id = row.view.id.as_str();
    for (saved, effective, own) in [
        (vec![(TOOL_GH, Off)], Off, None),
        (vec![(reference_id.as_str(), Off)], Off, None),
        (vec![(reference_id.as_str(), Search)], Search, None),
        (vec![("work-tool", Off)], Off, None),
        (vec![(TOOL_GH, Off), (TOOL, Search)], Search, Some(Search)),
        (
            vec![(reference_id.as_str(), Off), (package_id, Pinned)],
            Pinned,
            Some(Pinned),
        ),
    ] {
        let inventory = snapshot(vec![listed.clone()], &saved);
        let row = inventory.row(package_id).unwrap();
        assert_eq!(row.view.effective, Some(effective), "{saved:?}");
        // The page offers no reset for a choice the package doesn't have, and a
        // save doesn't touch what is stored for the reference.
        assert_eq!(row.view.saved_override, own, "{saved:?}");
        assert!(row
            .bound_legacy_choices
            .iter()
            .all(|key| *key == LegacyKey::Skill(TOOL.into())));
    }

    // One package can replace two references. If the person turned one of them off and
    // pinned the other, the skill stays off, whichever of the two comes first.
    let other = "github:example/skills#work-tool";
    for (off, pinned) in [(TOOL_GH, other), (other, TOOL_GH)] {
        let mut inputs = fixture();
        inputs.files = vec![placed(true)];
        inputs.packages = vec![
            installed(TOOL),
            replaced(),
            PackagePin::Replaced {
                reference: GithubReference::new(other).unwrap(),
                package: TOOL.into(),
            },
        ];
        inputs.choices.skills = [(off.to_owned(), Off), (pinned.to_owned(), Pinned)].into();
        let inventory = resolve(inputs);
        let row = inventory.row(package_id).unwrap();
        assert_eq!(row.view.effective, Some(Off), "{off} is off");
    }

    // Without the package the reference is back, with its own choice.
    let mut inputs = fixture();
    let mut file = github(TOOL_GH, "work-tool");
    file.metadata = placed(true).metadata;
    inputs.files = vec![file];
    inputs.persona = vec![listed];
    inputs.choices.skills.insert(TOOL_GH.into(), Off);
    let back = resolve(inputs);
    assert_eq!(back.rows().count(), 1);
    assert!(matches!(back.lookup(TOOL_GH), Lookup::Off));
}
