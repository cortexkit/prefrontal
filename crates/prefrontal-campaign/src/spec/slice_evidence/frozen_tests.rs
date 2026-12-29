use super::*;
use prefrontal_base::projects_consumer::{
    DisabledProjectsConsumer, EnumeratedProject, ExecutionBinding, ProjectAdmission,
    ProjectResolveVia, ProjectRootRecord, ProjectScope, ProjectsConsumer, ProjectsEnumerateResult,
    ProjectsResolveResult, RootApproval, RootIdentity, UnavailableCause,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;
use rusqlite::Connection;
use std::fs;
use std::{future::Future, pin::Pin};

fn git_fixture_command(root: &Path, args: &[&str]) -> String {
    let output = prefrontal_process::Command::git()
        .current_dir(root)
        .args([
            "-c",
            "user.name=Evidence Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().into()
}

struct FixtureProjects {
    workspace: String,
    sibling: ProjectRootRecord,
}

impl ProjectsConsumer for FixtureProjects {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn resolve_admission<'a>(
        &'a self,
        root: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        Box::pin(async move {
            let sibling = root == self.sibling.root;
            ProjectAdmission::Resolved {
                project_id: if sibling {
                    "sibling-project"
                } else {
                    "campaign-project"
                }
                .into(),
                via: ProjectResolveVia::Registered,
                gone: Some(false),
                workspace_root: Some(self.workspace.clone()),
                scope: ProjectScope {
                    matched_root: Some(root.into()),
                    roots: vec![root.into()],
                    root_records: sibling.then(|| vec![self.sibling.clone()]),
                    ..Default::default()
                },
            }
        })
    }

    fn enumerate(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + '_>>
    {
        Box::pin(async {
            Ok(ProjectsEnumerateResult {
                workspaces: Vec::new(),
                projects: vec![EnumeratedProject {
                    project_id: "sibling-project".into(),
                    name: "sibling".into(),
                    workspace_id: None,
                    roots: vec![self.sibling.root.clone()],
                    rootless: false,
                    root_records: Some(vec![self.sibling.clone()]),
                    implicit: false,
                    ref_kind: "registered".into(),
                    device_fingerprint: None,
                    last_route_activity_ms: None,
                }],
                generation: 1,
            })
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

fn fixture_projects(workspace: &Path, sibling: &Path) -> SharedProjectsConsumer {
    fs::write(
        sibling.join(".git/cortexkit-root-incarnation"),
        "a".repeat(64),
    )
    .unwrap();
    let root = sibling.to_str().unwrap();
    let (_, incarnation) =
        prefrontal_base::task_lifecycle::launch_admission::read_checkout_identity(root).unwrap();
    SharedProjectsConsumer::new(Arc::new(FixtureProjects {
        workspace: workspace.to_str().unwrap().into(),
        sibling: ProjectRootRecord {
            root: root.into(),
            replaced_roots: Vec::new(),
            remotes: Vec::new(),
            identity: Some(RootIdentity::Bound),
            incarnation: Some(incarnation),
            registration_epoch: Some("fixture-epoch".into()),
            approval: Some(RootApproval {
                state: "approved".into(),
                journal_seq: Some(1),
            }),
        },
    }))
}

#[test]
fn standalone_sibling_pin_is_not_a_local_fence_claim() {
    let text = "sibling at 633ecb898a7b1ec1830ac5e13916073ba848d67c: src/fixtures/\nEdit `src/implementation.rs`.";
    assert_eq!(
        crate::spec::runtime::folded_spec_path_citations(text).unwrap(),
        BTreeSet::from(["src/implementation.rs".to_string()]),
    );
}

#[tokio::test]
async fn refire_freezes_standalone_sibling_directory_for_each_slice() {
    use crate::spec::runtime::{
        assemble_spec_refire_draft, ensure_spec_refire_required_sections, spec_document_from_draft,
        validate_spec_draft_snapshot_with_section_gate,
    };

    let scratch = ScratchDir::new("refire-standalone-sibling");
    let workspace = scratch.path().canonicalize().unwrap();
    let workspace = prefrontal_process::strip_windows_verbatim_prefix(&workspace).into_owned();
    let own = workspace.join("campaign");
    let sibling = workspace.join("sibling");
    for root in [&own, &sibling] {
        fs::create_dir(root).unwrap();
        git_fixture_command(root, &["init", "--quiet"]);
    }
    let directory = "test-vectors/example-v1/";
    let files = [
        ("README.md", "fixture documentation\n"),
        ("SHA256SUMS", "fixture checksums\n"),
        ("nested/vector.json", "{\"fixture\": true}\n"),
    ];
    fs::create_dir_all(sibling.join(directory).join("nested")).unwrap();
    for (name, bytes) in files {
        fs::write(sibling.join(directory).join(name), bytes).unwrap();
    }
    fs::create_dir(sibling.join("oversized")).unwrap();
    fs::write(
        sibling.join("oversized/vector.txt"),
        vec![b'x'; SLICE_EVIDENCE_BYTE_CAP as usize + 1],
    )
    .unwrap();
    git_fixture_command(&sibling, &["add", "--", directory, "oversized"]);
    git_fixture_command(&sibling, &["commit", "--quiet", "-m", "Pinned fixtures"]);
    let sha = git_fixture_command(&sibling, &["rev-parse", "HEAD"]);
    fs::write(
        sibling.join(directory).join("README.md"),
        "not the pinned bytes",
    )
    .unwrap();

    let projects = fixture_projects(&workspace, &sibling);
    let db = workspace.join("store.db");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("prefrontal", db.to_string_lossy())).unwrap(),
    );
    let conn = Connection::open(db).unwrap();
    let insert = |id, source: Option<&str>, document: &SpecDocument| {
        conn.execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json,
                                 resolved_scope_json, phase, created_at, updated_at,
                                 caller_origin_dir, caller_project_id, caller_project_id_provisional)
             VALUES (?1, 'spec', 'primary', ?2, '{}', '{}', 'dispatch', 1, 1, ?2, 'campaign-project', 0)",
            rusqlite::params![id, own.to_str().unwrap()],
        ).unwrap();
        conn.execute(
            "INSERT INTO campaign (campaign_id, phase, spec_rounds_used, spec_document_json,
                                  spec_draft_path, refired_from, created_at, updated_at)
             VALUES (?1, 'dispatch', 7, ?2, 'fixtures.md', ?3, 1, 1)",
            rusqlite::params![id, serde_json::to_string(document).unwrap(), source],
        )
        .unwrap();
    };
    let citation = format!("sibling at {sha}: {directory}");
    let mut source: SpecDocument = serde_json::from_value(json!({
        "schema": 1,
        "sections": {"intent": citation},
        "validation_notes": [],
    }))
    .unwrap();
    ensure_spec_refire_required_sections(&mut source);
    insert("ct_source", None, &source);
    let source_record = store.get_campaign("ct_source").unwrap().unwrap();
    let draft = assemble_spec_refire_draft(
        own.to_str().unwrap(),
        &source_record,
        "ct_source",
        1,
        1,
        &source,
        None,
        false,
        None,
        None,
        &[],
        &Default::default(),
    )
    .unwrap();
    let successor = spec_document_from_draft(
        &validate_spec_draft_snapshot_with_section_gate(
            own.join("refire.md"),
            draft.body.into_bytes(),
            None,
            true,
        )
        .unwrap(),
    );
    assert_eq!(successor.sections["intent"].trim_end(), citation);
    insert("ct_refire", Some("ct_source"), &successor);

    let mut invalid = successor.clone();
    let unknown = "b".repeat(sha.len());
    invalid.sections.insert("intent".into(), format!(
        "not-registered at {sha}: {directory}\nsibling at {unknown}: {directory}\nsibling at {sha}: oversized/"
    ));
    let warning = preflight_standalone_pins(&projects, &own, &invalid.sections, &[]).await;
    let fold_error = validate_fold(&store, &projects, "ct_refire", &invalid, None)
        .await
        .unwrap_err()
        .to_string();
    for diagnostic in [&warning, &fold_error] {
        for expected in [
            "not-registered",
            &unknown,
            "not found",
            "oversized/",
            "evidence cap",
        ] {
            assert!(diagnostic.contains(expected), "{diagnostic}");
        }
    }

    for (campaign, doc) in [("ct_source", &source), ("ct_refire", &successor)] {
        validate_fold(&store, &projects, campaign, doc, None)
            .await
            .unwrap();
        let frozen = freeze_for_mint(&store, &projects, campaign, Vec::new())
            .await
            .unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id=?2",
            rusqlite::params![frozen, campaign],
        )
        .unwrap();
    }
    fs::remove_dir_all(&sibling).unwrap();

    let offline = SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer));
    for campaign in ["ct_refire", "ct_source"] {
        for role in ["s1", "s2"] {
            let slice = format!("{campaign}-{role}");
            conn.execute(
                "INSERT INTO work_items (id, type, title, status, created_at, updated_at,
                                        campaign_id, campaign_revision, campaign_role)
                 VALUES (?1, 'task', ?1, 'open', 1, 1, ?2, 7, ?3)",
                rusqlite::params![slice, campaign, role],
            )
            .unwrap();
            let evidence = gather(&store, &offline, &slice).await.unwrap().unwrap();
            let checkout = workspace.join(&slice);
            write(&checkout, &evidence).unwrap();
            let folder = checkout.join(EVIDENCE_FOLDER);
            let manifest: Value =
                serde_json::from_slice(&fs::read(folder.join("manifest.json")).unwrap()).unwrap();
            let entries = manifest["files"].as_array().unwrap();
            assert_eq!(entries.len(), files.len(), "{slice}: {manifest}");
            for (file, bytes) in files {
                let path = format!("{directory}{file}");
                let entry = entries.iter().find(|entry| entry["path"] == path).unwrap();
                assert_eq!(entry["revision"], sha);
                assert_eq!(
                    fs::read(checkout.join(entry["contextPath"].as_str().unwrap())).unwrap(),
                    bytes.as_bytes(),
                );
            }
        }
    }
}

#[test]
fn slice_brief_bounds_frozen_includes_without_listing_pinned_citations() {
    let make_file = |kind: &str, path: String| FrozenFile {
        provenance: json!({"kind": kind, "path": path}),
        path,
        bytes: Vec::new(),
    };
    let mut evidence = SliceEvidence {
        files: vec![make_file("pinnedReference", "pinned-only.md".into())],
        omitted: Vec::new(),
        unresolved: Vec::new(),
        internal_docs: Vec::new(),
    };
    assert!(evidence.brief_frozen_includes().is_empty());

    evidence.files.extend((0..42).map(|i| {
        make_file(
            "campaignInclude",
            format!(".cortexkit/internal-docs/{i:02}.md"),
        )
    }));
    let brief = evidence.brief_frozen_includes();
    assert_eq!(
        brief.lines().filter(|line| line.starts_with("- ")).count(),
        40
    );
    assert!(brief.contains("source:\".cortexkit/internal-docs/39.md\" -> checkout:\".cortexkit/prefrontal/evidence/slice/.cortexkit/internal-docs/39.md\""));
    assert!(!brief.contains("40.md"));
    assert!(!brief.contains("pinned-only.md"));
    assert!(brief.contains("2 more frozen files"));
    assert!(brief.contains(".cortexkit/prefrontal/evidence/slice/manifest.json"));
}

#[test]
fn slice_frozen_internal_docs_do_not_shadow_tracked_files_or_place_excerpts_at_source_paths() {
    let scratch = ScratchDir::new("slice-frozen-doc-placements");
    let checkout = scratch.path();
    git_fixture_command(checkout, &["init", "--quiet"]);
    let docs = ".cortexkit/internal-docs";
    let tracked = format!("{docs}/tracked.md");
    let ignored = format!("{docs}/ignored.md");
    let excerpt = format!("{docs}/excerpt.md");
    fs::create_dir_all(checkout.join(docs)).unwrap();
    fs::write(checkout.join(&tracked), "integration tip contents").unwrap();
    git_fixture_command(checkout, &["add", "--", &tracked]);
    fs::write(checkout.join(".gitignore"), format!("/{docs}/\n")).unwrap();
    let file = |path: &str, excerpt: bool| FrozenFile {
        path: path.into(),
        bytes: b"frozen contents".to_vec(),
        provenance: json!({
            "kind": "campaignInclude", "path": path,
            "frozenInclude": { "selection": { "excerpt": excerpt } },
        }),
    };
    write(
        checkout,
        &SliceEvidence {
            files: vec![
                file(&tracked, false),
                file(&ignored, false),
                file(&excerpt, true),
            ],
            omitted: Vec::new(),
            unresolved: Vec::new(),
            internal_docs: Vec::new(),
        },
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(checkout.join(&tracked)).unwrap(),
        "integration tip contents"
    );
    assert_eq!(
        fs::read_to_string(checkout.join(&ignored)).unwrap(),
        "frozen contents"
    );
    assert!(!checkout.join(&excerpt).exists());
    for path in [tracked, ignored, excerpt] {
        assert_eq!(
            fs::read_to_string(checkout.join(EVIDENCE_FOLDER).join(path)).unwrap(),
            "frozen contents"
        );
    }
}

#[test]
fn slice_hydrates_frozen_image_after_text_uses_its_byte_cap() {
    use crate::consult::evidence_images::ImageBudget;
    use crate::consult::runtime::{
        freeze_evidence_includes_at, freeze_evidence_includes_with_images,
        seed_frozen_include_evidence,
    };
    use crate::consult::service_items::PreparedEvidenceSnapshot;
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    let scratch = ScratchDir::new("slice-frozen-image");
    let root = scratch.path().canonicalize().unwrap();
    git_fixture_command(&root, &["init", "--quiet"]);
    fs::create_dir(root.join("context")).unwrap();
    let text_path = "context/a-spec.md";
    let image_path = "context/z-mockup.png";
    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGQCAAAIAAQ24LCmAAAAAElFTkSuQmCC").unwrap();
    fs::write(root.join(text_path), "design notes\n").unwrap();
    fs::write(root.join(image_path), &png).unwrap();
    git_fixture_command(&root, &["add", "--", "context"]);
    git_fixture_command(&root, &["commit", "--quiet", "-m", "Pinned evidence"]);
    let commit = git_fixture_command(&root, &["rev-parse", "HEAD"]);
    let includes = freeze_evidence_includes_with_images(
        &root,
        &["context".into()],
        &commit,
        Some(&mut ImageBudget::default()),
    )
    .unwrap();
    assert_eq!(
        includes
            .iter()
            .filter(|file| file.record.is_frozen())
            .count(),
        2
    );
    assert_eq!(includes[1].bytes, png);
    let explicit = freeze_evidence_includes_with_images(
        &root,
        &[image_path.into()],
        &commit,
        Some(&mut ImageBudget::default()),
    )
    .unwrap();
    assert_eq!(explicit[0].bytes, png);
    assert_eq!(
        freeze_evidence_includes_at(&root, &[image_path.into()], &commit)
            .unwrap_err()
            .code,
        "evidence_include_binary"
    );
    fs::remove_file(root.join(image_path)).unwrap();

    let db = root.join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("prefrontal", db.to_string_lossy())).unwrap();
    let conn = Connection::open(db).unwrap();
    let manifest =
        serde_json::to_string(&includes.iter().map(|file| &file.record).collect::<Vec<_>>())
            .unwrap();
    conn.execute(
        "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json,
                             resolved_scope_json, phase, created_at, updated_at, evidence_head_sha, evidence_includes_json,
                             caller_origin_dir, caller_project_id, caller_project_id_provisional)
         VALUES ('ct_frozen_image', 'spec', 'primary', ?1, '{}', '{}', 'dispatch', 1, 1, ?2, ?3, ?1, 'fixture-project', 0)",
        rusqlite::params![root.to_str().unwrap(), commit, manifest],
    ).unwrap();
    conn.execute(
        "INSERT INTO campaign (campaign_id, phase, spec_rounds_used, spec_document_json, created_at, updated_at)
         VALUES ('ct_frozen_image', 'dispatch', 1, '{}', 1, 1)", [],
    ).unwrap();
    seed_frozen_include_evidence(
        &store,
        "ct_frozen_image",
        &PreparedEvidenceSnapshot {
            draft_evidence_paths: None,
            head_sha: commit,
            revision: None,
            includes,
            named_paths: Vec::new(),
            comparison: None,
            package_ceiling_estimates: Default::default(),
        },
    )
    .unwrap();

    let plan = campaign_plan(&store, "ct_frozen_image", Vec::new()).unwrap();
    let roots = RootDirectory {
        own: root.clone(),
        named: BTreeMap::new(),
        registry_gap: None,
    };
    let evidence = resolve(plan, &roots, 1);
    assert!(evidence.unresolved.is_empty());
    let checkout = root.join("slice");
    write(&checkout, &evidence).unwrap();
    assert_eq!(
        fs::read(checkout.join(EVIDENCE_FOLDER).join(text_path)).unwrap(),
        b"d"
    );
    assert_eq!(
        fs::read(checkout.join(EVIDENCE_FOLDER).join(image_path)).unwrap(),
        png
    );
}

#[tokio::test]
async fn mint_freezes_compact_text_and_preserves_cut_bytes_without_writing_omissions() {
    let scratch = ScratchDir::new("mint-frozen-evidence");
    let root = scratch.path();
    git_fixture_command(root, &["init", "--quiet"]);
    let cap = SLICE_EVIDENCE_BYTE_CAP as usize;
    let line = "fn hello() { println!(\"Café\"); }\n";
    let mut text = line.repeat((cap - 1) / line.len());
    text.extend(std::iter::repeat_n(' ', cap - 1 - text.len()));
    let cut = b"This file exceeds the cap.\n";
    for (name, bytes) in [
        ("a-code.txt", text.as_bytes()),
        ("b-utf8.txt", "é\n".as_bytes()),
        ("c-cut.txt", cut.as_slice()),
        ("d-empty.txt", b""),
    ] {
        fs::write(root.join(name), bytes).unwrap();
    }
    git_fixture_command(root, &["add", "--", "."]);
    git_fixture_command(root, &["commit", "--quiet", "-m", "Pinned evidence"]);
    let commit = git_fixture_command(root, &["rev-parse", "HEAD"]);

    let db = root.join("store.db");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("prefrontal", db.to_string_lossy())).unwrap(),
    );
    let conn = Connection::open(db).unwrap();
    conn.execute(
        "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json,
                             resolved_scope_json, phase, created_at, updated_at,
                             caller_origin_dir, caller_project_id, caller_project_id_provisional)
         VALUES ('ct_frozen', 'spec', 'primary', ?1, '{}', '{}', 'dispatch', 1, 1, ?1, 'fixture-project', 0)",
        [root.to_str().unwrap()],
    ).unwrap();
    conn.execute(
        "INSERT INTO campaign (campaign_id, phase, spec_rounds_used, spec_document_json, created_at, updated_at)
         VALUES ('ct_frozen', 'dispatch', 7, '{}', 1, 1)",
        [],
    ).unwrap();
    let projects = SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer));
    let raw = freeze_for_mint(
        &store,
        &projects,
        "ct_frozen",
        vec![format!("`*.txt` at commit {commit}")],
    )
    .await
    .unwrap();
    assert!(
        raw.len() * 5 < text.len() * 6,
        "{} bytes of JSON",
        raw.len()
    );
    let document: Value = serde_json::from_str(&raw).unwrap();
    let pack = &document["frozenSliceEvidence"];
    let files = pack["files"].as_array().unwrap();
    assert_eq!(files.len(), 3);
    assert_eq!(files[0]["text"].as_str(), Some(text.as_str()));
    assert!(files[0].get("bytes").is_none());
    assert_eq!(files[1]["encoding"], "base64");
    assert_eq!(files[1]["bytes"], "ww=="); // The first byte of é, not a replacement character.
    assert_eq!(files[2]["text"], "");
    let omitted = pack["omitted"].as_array().unwrap();
    assert_eq!(omitted.len(), 1);
    assert_eq!(omitted[0]["provenance"]["path"], "c-cut.txt");
    assert!(omitted[0].get("bytes").is_none() && omitted[0].get("text").is_none());

    conn.execute(
        "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id='ct_frozen'",
        [&raw],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO work_items (id, type, title, status, created_at, updated_at,
                                 campaign_id, campaign_revision, campaign_role)
         VALUES ('slice', 'task', 'Slice', 'open', 1, 1, 'ct_frozen', 7, 's1')",
        [],
    )
    .unwrap();
    let evidence = gather(&store, &projects, "slice").await.unwrap().unwrap();
    assert!(evidence
        .brief_gaps()
        .contains("c-cut.txt (omitted; no copy"));

    let checkout = root.join("slice");
    write(&checkout, &evidence).unwrap();
    let folder = checkout.join(EVIDENCE_FOLDER);
    let pinned = folder
        .join("pinned")
        .join(root_name(root))
        .join(&commit[..12]);
    assert_eq!(
        fs::read(pinned.join("a-code.txt")).unwrap(),
        text.as_bytes()
    );
    assert_eq!(fs::read(pinned.join("b-utf8.txt")).unwrap(), [0xc3]);
    assert!(!pinned.join("c-cut.txt").exists());
    assert!(fs::read(pinned.join("d-empty.txt")).unwrap().is_empty());
    let manifest: Value =
        serde_json::from_slice(&fs::read(folder.join("manifest.json")).unwrap()).unwrap();
    let omitted = manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["path"] == "c-cut.txt")
        .unwrap();
    assert_eq!(omitted["truncated"]["originalBytes"], cut.len());
    assert_eq!(omitted["truncated"]["originalSha256"], sha256_hex(cut));
    assert_eq!(omitted["truncated"]["keptBytes"], 0);
    assert!(omitted.get("contextPath").is_none());
}

#[test]
fn mixed_frozen_pack_and_legacy_arrays_write_the_same_bytes() {
    let files = [
        ("pinned/text.txt", "Quoted \"text\" and café\r\n".as_bytes()),
        ("pinned/binary.bin", b"\x00\xff\x80\x00".as_slice()),
    ];
    let provenance = |path, bytes| {
        json!({
            "kind": "pinnedReference", "path": path, "sha256": sha256_hex(bytes),
        })
    };
    let new_pack = reviewed::freeze(
        SliceEvidence {
            files: files
                .iter()
                .map(|&(path, bytes)| FrozenFile {
                    path: path.into(),
                    bytes: bytes.to_vec(),
                    provenance: provenance(path, bytes),
                })
                .collect(),
            omitted: Vec::new(),
            unresolved: Vec::new(),
            internal_docs: Vec::new(),
        },
        3,
    );
    let mut legacy_files = files
        .iter()
        .map(|&(path, bytes)| {
            json!({
                "path": path, "bytes": bytes, "provenance": provenance(path, bytes),
            })
        })
        .collect::<Vec<_>>();
    legacy_files.push(json!({
        "path": "pinned/cap-cut.txt", "bytes": [], "provenance": {
            "kind": "pinnedReference", "path": "cap-cut.txt", "sha256": sha256_hex(b""),
            "truncated": {"keptBytes": 0, "originalBytes": 5, "originalSha256": sha256_hex(b"hello")},
        },
    }));

    let scratch = ScratchDir::new("mixed-frozen-evidence");
    let roots = RootDirectory {
        own: scratch.path().into(),
        named: BTreeMap::new(),
        registry_gap: None,
    };
    for (name, pack) in [
        ("new", new_pack),
        ("legacy", json!({"revision": 3, "files": legacy_files})),
    ] {
        let raw = json!({"frozenSliceEvidence": pack}).to_string();
        let document = reviewed::load(&raw, 3).unwrap();
        let plan = SlicePlan {
            campaign_root: roots.own.clone(),
            pack: Vec::new(),
            references: Vec::new(),
            frozen_references: document.frozen.clone().unwrap(),
            unresolved: Vec::new(),
            internal_docs: Vec::new(),
        };
        let evidence = resolve(plan, &roots, SLICE_EVIDENCE_BYTE_CAP);
        let checkout = scratch.path().join(name);
        write(&checkout, &evidence).unwrap();
        let folder = checkout.join(EVIDENCE_FOLDER);
        assert_eq!(evidence.files.len(), files.len(), "{name}");
        for (path, expected) in files {
            assert_eq!(
                fs::read(folder.join(path)).unwrap(),
                expected,
                "{name}: {path}"
            );
        }
        if name == "legacy" {
            assert!(!folder.join("pinned/cap-cut.txt").exists());
            assert!(evidence
                .brief_gaps()
                .contains("cap-cut.txt (omitted; no copy"));
        }
    }
}
