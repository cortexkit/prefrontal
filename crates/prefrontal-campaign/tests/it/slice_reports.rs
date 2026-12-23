use prefrontal_base::worktree_runtime::HydrationEnrichment;
use prefrontal_campaign::spec::{hydration_enrichment::SliceHydrationEnrichment, slice_reports};
use prefrontal_core::manager::{task_record::RecordTaskInput, ManagerTaskStore};
use prefrontal_core::work_graph::{store::WorkGraphStore, types::WorkItemDepType};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;
use rusqlite::{params, Connection};

#[test]
fn slice_report_hydration_reads_a_32_slice_graph_once() {
    let scratch = ScratchDir::new("slice-report-hydration");
    let db = scratch.path().join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("slice-reports", db.to_string_lossy())).unwrap();
    let conn = Connection::open(db).unwrap();
    conn.execute(
        "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json,
                             resolved_scope_json, phase, created_at, updated_at,
                             caller_origin_dir, caller_project_id, caller_project_id_provisional)
         VALUES ('ct_report', 'spec', 'primary', ?1, '{}', '{}', 'dispatch', 1, 1, ?1, 'fixture-project', 0)",
        [scratch.path().to_string_lossy().as_ref()],
    )
    .unwrap();
    let item = |id: &str,
                campaign: &str,
                revision: i64,
                role: &str,
                status: &str,
                merged: Option<&str>| {
        conn.execute(
            "INSERT INTO work_items (id, type, title, description, status, created_at, updated_at,
                                    campaign_id, campaign_revision, campaign_role, requires_merged_ref, merged_ref)
             VALUES (?1, 'task', ?1, ?2, ?3, 1, 1, ?4, ?5, ?6, 1, ?7)",
            params![id, "x".repeat(4096), status, campaign, revision, role, merged],
        ).unwrap();
    };
    for i in 1..=32 {
        item(
            &format!("slice-{i:02}"),
            "ct_report",
            2,
            &format!("s{i}"),
            if i <= 3 { "done" } else { "open" },
            (i <= 2).then_some("merged-commit"),
        );
        item(
            &format!("verify-{i:02}"),
            "ct_report",
            2,
            &format!("s{i}v"),
            "open",
            None,
        );
    }
    item(
        "old-slice",
        "ct_report",
        1,
        "s1",
        "done",
        Some("old-commit"),
    );
    item(
        "foreign-slice",
        "ct_foreign",
        2,
        "s1",
        "done",
        Some("foreign-commit"),
    );

    let blocks = |from, to| store.add_dep(from, to, WorkItemDepType::Blocks).unwrap();
    let target = "slice-32";
    blocks("verify-01", "slice-27");
    blocks("old-slice", "slice-28");
    blocks("foreign-slice", "slice-29");

    let check = |target, label, expected: &[&str], settlement_reads: usize| {
        let before = store.connection_access_call_count();
        assert_eq!(slice_reports::source(&store, target).unwrap(), label);
        assert_eq!(
            store.connection_access_call_count() - before,
            1,
            "dispatch graph selection"
        );
        let before = store.connection_access_call_count();
        let (source, reports) = slice_reports::collect(&store, target).unwrap();
        assert_eq!(
            store.connection_access_call_count() - before,
            1 + settlement_reads,
            "one graph selection read, apart from settlement and delivery reads"
        );
        assert_eq!(source, label);
        assert_eq!(
            reports
                .iter()
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        for (id, report) in reports {
            assert!(
                report.starts_with(&format!(
                    "# {id}\n\nSlice: {id}\nMerged commit: merged-commit\nSelection: {label}\n"
                )),
                "{report}"
            );
        }
    };

    check("verify-01", "not a campaign slice", &[], 0);
    // Edges from verifiers, older revisions, or another campaign do not disable fallback.
    check(
        target,
        "all settled earlier slices (no slice blocks edges)",
        &["slice-01", "slice-02"],
        8,
    );
    blocks("slice-01", target);
    blocks("slice-03", target); // Done, but no merged ref.
    blocks("slice-04", target); // Not done.
    check(target, "slice blocks edges", &["slice-01"], 5);
    check("slice-31", "slice blocks edges", &[], 0);

    let task = "bg_slice_report_hydration";
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                parent_directory: Some(scratch.path().to_string_lossy().into_owned()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store.link_execution(target, task).unwrap();
    let before = store.connection_access_call_count();
    assert!(SliceHydrationEnrichment
        .begin(&store, task)
        .unwrap()
        .is_some());
    // One execution lookup, one graph query and five settlement/delivery reads.
    assert_eq!(store.connection_access_call_count() - before, 7);
}
