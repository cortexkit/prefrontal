use super::*;
use crate::internal_docs::{capture, copied_launch_hashes, PreparedDocs};
use std::os::unix::fs::PermissionsExt;

const RUN: &str = ".cortexkit/scripts/run.sh";
const TOOL: &str = ".cortexkit/scripts/tool.sh";
const UNCHANGED: &str = ".cortexkit/scripts/unchanged.sh";
const REPORT: &str = ".cortexkit/internal-docs/audits/report.md";

fn set_mode(root: &str, path: &str, mode: u32) {
    let permissions = std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(Path::new(root).join(path), permissions).unwrap();
}

fn owner_can_execute(root: &str, path: &str) -> bool {
    let metadata = std::fs::metadata(Path::new(root).join(path)).unwrap();
    metadata.permissions().mode() & 0o100 != 0
}

#[test]
fn a_script_whose_execute_bit_alone_changed_is_delivered() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrated-script-mode");
    for (path, mode) in [
        (RUN, 0o644),
        (TOOL, 0o755),
        (UNCHANGED, 0o755),
        (REPORT, 0o644),
    ] {
        write_hydration_input(&wt.repo_root, path, "#!/bin/sh\nexit 0\n");
        set_mode(&wt.repo_root, path, mode);
    }
    let prompt = format!("Read `{RUN}`, `{TOOL}`, `{UNCHANGED}` and `{REPORT}`");
    hydrate_task_context(&mut wt, Some(&prompt), None).unwrap();
    let delivered = |wt: &TaskWorktree| {
        capture(&wt.path, Some(&wt.repo_root))
            .unwrap()
            .into_iter()
            .map(|doc| {
                assert!(doc.content_base64.is_some(), "{doc:?}");
                doc.path
            })
            .collect::<Vec<_>>()
    };
    assert!(delivered(&wt).is_empty(), "nothing changed yet");

    set_mode(&wt.path, RUN, 0o755);
    set_mode(&wt.path, TOOL, 0o644);
    // A document has no execute bit to deliver, and for a script only the owner's counts.
    set_mode(&wt.path, REPORT, 0o755);
    set_mode(&wt.path, UNCHANGED, 0o700);
    assert_eq!(delivered(&wt), [RUN, TOOL]);

    let snapshot = serde_json::to_string(&capture(&wt.path, Some(&wt.repo_root)).unwrap()).unwrap();
    PreparedDocs::prepare_with_launch_hashes(
        &wt.repo_root,
        "wi_script_mode",
        &[snapshot],
        Some(copied_launch_hashes(&wt.path)),
    )
    .unwrap()
    .copy()
    .unwrap()
    .commit();
    assert!(owner_can_execute(&wt.repo_root, RUN));
    assert!(!owner_can_execute(&wt.repo_root, TOOL));
    assert!(owner_can_execute(&wt.repo_root, UNCHANGED));

    // A record without a mode says nothing about the bit, so only the bytes count.
    let mut record = read_hydration_manifest(&wt.path).unwrap();
    record.files.clear();
    write_hydration_manifest(&wt.path, &record).unwrap();
    assert!(delivered(&wt).is_empty());

    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// The worker edits a script while somebody changes only its execute bit in the main checkout,
/// before settle plans the copy or just before it swaps the files.
#[test]
fn a_main_checkout_script_whose_execute_bit_changed_is_not_replaced() {
    use crate::internal_docs::test_hooks;
    for (launched, chmodded) in [(0o755, 0o644), (0o644, 0o755)] {
        for during_copy in [false, true] {
            let (root, mut wt, _) = selective_hydration_fixture("main-script-mode");
            write_hydration_input(&wt.repo_root, RUN, "launch\n");
            set_mode(&wt.repo_root, RUN, launched);
            hydrate_task_context(&mut wt, Some(&format!("Read `{RUN}`")), None).unwrap();
            std::fs::write(Path::new(&wt.path).join(RUN), "worker\n").unwrap();
            let snapshot =
                serde_json::to_string(&capture(&wt.path, Some(&wt.repo_root)).unwrap()).unwrap();
            let prepared = PreparedDocs::prepare_with_launch_hashes(
                &wt.repo_root,
                "wi_main_mode",
                &[snapshot],
                Some(copied_launch_hashes(&wt.path)),
            )
            .unwrap();
            if during_copy {
                let main = wt.repo_root.clone();
                test_hooks::set(&test_hooks::BEFORE_EXCHANGE, move || {
                    set_mode(&main, RUN, chmodded)
                });
            } else {
                set_mode(&wt.repo_root, RUN, chmodded);
            }
            prepared.copy().unwrap().commit();

            let main = Path::new(&wt.repo_root);
            let case = format!("{launched:o} to {chmodded:o}, during copy: {during_copy}");
            assert_eq!(
                std::fs::read(main.join(RUN)).unwrap(),
                b"launch\n",
                "{case}"
            );
            assert_eq!(
                owner_can_execute(&wt.repo_root, RUN),
                chmodded == 0o755,
                "{case}"
            );
            let beside = main.join(".cortexkit/scripts/run.wi_main_mode.sh");
            assert_eq!(std::fs::read(beside).unwrap(), b"worker\n", "{case}");
            assert!(remove_task_worktree(&wt, true).removed);
            let _ = std::fs::remove_dir_all(root);
        }
    }
}
