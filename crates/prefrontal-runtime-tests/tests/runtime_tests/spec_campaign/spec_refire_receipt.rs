#[cfg(test)]
mod spec_refire_receipt_tests {
    use crate::clock::now_ms;
    use crate::manager_runtime::tests::runtime;
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use prefrontal_campaign::campaign::scaffolding::sha256_bytes;
    use prefrontal_campaign::consult::service_items::EvidenceIncludeRecord;
    use prefrontal_campaign::spec::runtime::{
        spec_document_from_draft, validate_spec_draft_snapshot_for_fire,
    };
    use prefrontal_core::consult::{ConsultStore, SpecDraftSnapshot, SpecValidationStore};
    use serde_json::json;

    #[tokio::test]
    async fn spec_refire_receipt_distinguishes_include_entries_from_frozen_files() {
        let rt = runtime();
        let root = &rt.core_ctx.project_root;
        let git = |args: &[&str]| {
            let output = prefrontal_process::Command::new("git")
                .args(args)
                .current_dir(root)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        git(&["init", "-q"]);
        git(&["config", "user.name", "Spec Receipt Test"]);
        git(&["config", "user.email", "spec@example.invalid"]);
        std::fs::create_dir(root.join("context")).unwrap();
        std::fs::write(root.join("context/one.md"), "first source\n").unwrap();
        for index in 1..=11 {
            std::fs::write(root.join(format!("context/text{index:02}.md")), "source\n").unwrap();
        }
        let png_base64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGQCAAAIAAQ24LCmAAAAAElFTkSuQmCC";
        let png = STANDARD.decode(png_base64).unwrap();
        std::fs::write(root.join("context/mockup.dat"), &png).unwrap();
        std::fs::write(root.join("context/raw.bin"), b"raw\0data").unwrap();
        for index in 1..=19 {
            std::fs::write(root.join(format!("context/z{index:02}.bin")), b"raw\0data").unwrap();
        }
        let mut oversized = png;
        oversized.resize(8 * 1024 * 1024 + 1, 0);
        std::fs::write(root.join("context/oversized.png"), oversized).unwrap();
        // The runtime's database, lease files and assembled drafts are not
        // repository evidence.
        std::fs::write(root.join(".gitignore"), "/*\n!/context/\n!/.gitignore\n").unwrap();
        git(&["add", "context", ".gitignore"]);
        git(&["commit", "-qm", "evidence fixture"]);

        let source_id = "ct_include_counts_source";
        let now = now_ms();
        crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::create_test_campaign(&rt, source_id, now);
        crate::runtime_tests::spec_campaign::spec::owner_loop_unit_tests::seed_frozen_spec_aggregator(&rt, source_id);
        let path = root.join("draft.md");
        let body = crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
            .replacen(
                "---\ntitle:",
                "---\nevidence: { include: [context] }\ntitle:",
                1,
            );
        std::fs::write(&path, &body).unwrap();
        let draft = validate_spec_draft_snapshot_for_fire(
            path.clone(),
            body.as_bytes().to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&draft);
        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        // The shared lightweight runtime omits the identity-cutover columns;
        // refire admission stamps them exactly as ordinary evidence tests do.
        connection
            .execute_batch(
                "


             ",
            )
            .unwrap();
        connection
            .execute(
                "UPDATE consult SET consult_kind='spec',phase='done' WHERE consult_id=?1",
                [source_id],
            )
            .unwrap();
        connection.execute(
            "UPDATE campaign SET phase='done',spec_document_json=?2,spec_draft_path=?3 WHERE campaign_id=?1",
            rusqlite::params![source_id, serde_json::to_string(&document).unwrap(), path.to_string_lossy()],
        ).unwrap();
        drop(connection);
        rt.store
            .backfill_spec_draft_snapshot(
                source_id,
                &SpecDraftSnapshot {
                    draft_path: path.to_string_lossy().into_owned(),
                    draft_digest: sha256_bytes(body.as_bytes()),
                    draft_bytes: body.into_bytes(),
                },
                now,
            )
            .unwrap();
        rt.store
            .record_spec_validation(&prefrontal_core::consult::SpecValidationRecord {
                consult_id: source_id.into(),
                validation_only: true,
                requested_at: now,
            })
            .unwrap();

        let receipt = rt
            .athena_consult_op(json!({
                "prompt": "", "refire": source_id, "mode": "mint_only",
                "callerKind": "primary", "callerSession": "parent", "callerProviderId": "provider",
                "callerDirectory": root,
                "availableModels": ["mock/classifier", "mock/member"],
            }))
            .await
            .unwrap();
        assert_eq!(receipt["includeEntries"], 1);
        assert_eq!(receipt["includedFiles"], 13);
        let line = receipt["evidenceInForce"].as_str().unwrap();
        assert!(line.contains("1 evidence.include entries"), "{line}");
        assert!(
            line.contains("include entries (+ added, - removed): context (13 files)"),
            "{line}"
        );
        assert!(
            line.contains("read fresh: 13 (context/mockup.dat, context/one.md,"),
            "{line}"
        );
        assert!(
            line.contains("context/text08.md, and 3 more); kept at frozen bytes: 0"),
            "{line}"
        );
        assert!(!line.contains("context/text09.md"), "{line}");
        let consult = rt
            .store
            .get_consult(receipt["consultId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let records: Vec<EvidenceIncludeRecord> =
            serde_json::from_str(&consult.evidence_includes_json).unwrap();
        let paths = records
            .iter()
            .filter(|record| !record.prompt_named && !record.sha256.is_empty())
            .map(|record| record.path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(&paths[..2], &["context/mockup.dat", "context/one.md"]);
        assert_eq!(paths.last(), Some(&"context/text11.md"));
        assert_eq!(receipt["skippedFiles"], 21);
        let skipped = &receipt["specSkippedEvidence"];
        let shown = skipped["files"].as_array().unwrap();
        assert!(shown.contains(&json!({"path": "context/raw.bin", "reason": "binary"})));
        assert!(shown.contains(&json!({"path": "context/oversized.png", "reason": "too large"})));
        // The separate skipped-evidence line shows ten paths and counts the rest.
        assert_eq!(shown.len(), 10);
        assert_eq!(shown.last().unwrap()["path"], "context/z08.bin");
        assert_eq!(skipped["remaining"], 11);
        assert!(!line.contains("context/raw.bin"), "{line}");
        assert!(!line.contains("context/oversized.png"), "{line}");
        let package_rows = rt
            .store
            .list_consult_evidence(&consult.consult_id, None)
            .unwrap();
        assert_eq!(
            package_rows.len(),
            12,
            "only the text files are in the text package"
        );
        let units = rt
            .store
            .list_consult_include_evidence(&consult.consult_id)
            .unwrap();
        let units = units
            .iter()
            .map(prefrontal_core::consult::evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let package = prefrontal_core::evidence::render::render_package(&units);
        assert!(package.contains("first source"), "{package}");
        assert!(
            !package.contains("mockup.dat") && !package.contains(png_base64),
            "{package}"
        );
        let gather_prompt =
            prefrontal_campaign::gather_evidence::runtime::gather_consult_prompt_for(&consult);
        assert!(gather_prompt.contains("context/one.md"), "{gather_prompt}");
        assert!(!gather_prompt.contains("mockup.dat"), "{gather_prompt}");
    }
}
