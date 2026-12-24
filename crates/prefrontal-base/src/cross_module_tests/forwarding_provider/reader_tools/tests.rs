use crate::forwarding_provider::reader_tools::tests::{
    body, commit, execute, notice_and_body, setup, show,
};
use crate::tool_result_pages::ReaderOutcome;
use prefrontal_process::Command;
use serde_json::{json, Value};
use std::path::Path;

fn collect_pages(root: &Path, tool: &str, mut args: Value) -> (String, usize) {
    let mut full = String::new();
    let mut count = 0;
    loop {
        let outcome = crate::forwarding_provider::reader_tools::execute(root, tool, &args).unwrap();
        let reply = crate::tool_result_pages::reader_result(outcome.clone(), None);
        let shown = reply["content"][0]["text"].as_str().unwrap();
        assert!(shown.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
        count += 1;
        let page = match outcome {
            ReaderOutcome::Text(text) => {
                assert_eq!(count, 1);
                assert_eq!(shown, text);
                return (text, count);
            }
            ReaderOutcome::Page(page) => page,
            ReaderOutcome::Record { .. } => panic!("repository readers do not return records"),
        };
        assert!(shown.starts_with(page["text"].as_str().unwrap()));
        assert_eq!(reply["structuredContent"], page);
        assert!(!crate::tool_result_diagnostics::is_json_dump(tool, shown));
        assert_eq!(page["offset"], full.len());
        full.push_str(page["text"].as_str().unwrap());
        if page["next"].is_null() {
            break;
        }
        assert!(
            page["next_offset"].as_u64().unwrap() as usize
                > args["offset"].as_u64().unwrap_or(0) as usize
        );
        args = page["next"].clone();
    }
    (full, count)
}

#[test]
fn read_json_oversized_results_page_minified_and_pretty_json_losslessly() {
    let repo = setup();
    let data = json!({"entries": (0..2_000).map(|n| json!({"n":n,"text":"évidence \"quoted\" \\ unicode 文"})).collect::<Vec<_>>(), "long": "文\"\\".repeat(20_000)});
    for raw in [
        data.to_string(),
        serde_json::to_string_pretty(&data).unwrap(),
    ] {
        std::fs::write(repo.path().join("large.json"), &raw).unwrap();
        let (full, pages) = collect_pages(repo.path(), "read_json", json!({"path":"large.json"}));
        assert!(pages > 1);
        let (source, decoded) = full
            .split_once("\nDecoded JSON (presentation only; cite original lines above):\n")
            .unwrap();
        let expected_source = raw
            .lines()
            .enumerate()
            .map(|(i, line)| format!("{}: {line}\n", i + 1))
            .collect::<String>();
        assert_eq!(source, expected_source);
        assert_eq!(serde_json::from_str::<Value>(decoded).unwrap(), data);
    }
}

#[test]
fn git_history_oversized_results_page_whole_log_entries_and_complete_diffs() {
    let repo = setup();
    for n in 0..6 {
        let content = (0..800)
            .map(|line| format!("entry {n} line {line}: {}\n", "évidence ".repeat(12)))
            .collect::<String>();
        commit(
            &repo,
            &[("large", Some(&content))],
            &format!("entry {n}\n\n{}", "message body evidence\n".repeat(800)),
        );
    }
    for (args, git_args) in [
        (json!({"op":"log","count":6}), vec!["log", "-6"]),
        (
            json!({"op":"diff","from":"HEAD~1","to":"HEAD"}),
            vec!["diff", "--no-color", "HEAD~1", "HEAD"],
        ),
    ] {
        let raw = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(git_args)
            .output()
            .unwrap();
        assert!(raw.status.success());
        let expected = format!(
            "Checkout: {}\n{}",
            repo.path().display(),
            String::from_utf8(raw.stdout).unwrap()
        );
        assert!(expected.len() > crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
        let (full, pages) = collect_pages(repo.path(), "git_history", args.clone());
        assert!(pages > 1);
        assert_eq!(full, expected);
        if args["op"] == "log" {
            let first: Value =
                serde_json::from_str(&execute(repo.path(), "git_history", &args).unwrap()).unwrap();
            let next: Value =
                serde_json::from_str(&execute(repo.path(), "git_history", &first["next"]).unwrap())
                    .unwrap();
            assert!(next["text"].as_str().unwrap().starts_with("commit "));
        }
    }
}

#[test]
fn git_history_one_oversized_entry_pages_line_fragments_exactly_once() {
    let repo = setup();
    let message = format!(
        "one large entry\n\n{}\n{}",
        "evidence line\n".repeat(8_000),
        "é".repeat(50_000)
    );
    commit(&repo, &[("file", Some("updated\n"))], "entry to amend");
    let message_path = repo.path().join(".git/oversized-message");
    std::fs::write(&message_path, message).unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(repo.path())
        .args(["commit", "--amend", "-q", "-F"])
        .arg(message_path)
        .output()
        .unwrap()
        .status
        .success());
    let args = json!({"op":"log","count":1});
    let raw = Command::new("git")
        .arg("-C")
        .arg(repo.path())
        .args(["log", "-1"])
        .output()
        .unwrap();
    assert!(raw.status.success());
    let expected = format!(
        "Checkout: {}\n{}",
        repo.path().display(),
        String::from_utf8(raw.stdout).unwrap()
    );
    let (full, pages) = collect_pages(repo.path(), "git_history", args.clone());
    assert!(pages > 2);
    assert_eq!(full, expected);
    let mut next = args;
    let mut fragments = 0;
    loop {
        let text = execute(repo.path(), "git_history", &next).unwrap();
        let page: Value = serde_json::from_str(&text).unwrap();
        if page["entry_fragment"] == true {
            fragments += 1;
            assert!(page["fragment_note"]
                .as_str()
                .unwrap()
                .starts_with("This page holds part of one entry or line"));
        }
        if page["next"].is_null() {
            break;
        }
        next = page["next"].clone();
    }
    assert!(fragments > 1);
}

#[test]
fn git_history_file_line_range_keeps_original_numbers() {
    let repo = setup();
    let twelve: String = (1..=12).map(|n| format!("row {n}\n")).collect();
    commit(&repo, &[("twelve", Some(&twelve))], "twelve");
    assert_eq!(
        show(
            &repo,
            json!({"op":"show","rev":"HEAD:twelve","startLine":9,"endLine":11})
        )
        .unwrap(),
        " 9: row 9\n10: row 10\n11: row 11\n"
    );
    assert_eq!(
        show(
            &repo,
            json!({"op":"show","rev":"HEAD:twelve","startLine":11,"endLine":99})
        )
        .unwrap(),
        "11: row 11\n12: row 12\n",
        "an endLine past the end stops at the last line"
    );
    assert_eq!(
        show(&repo, json!({"op":"show","rev":"HEAD:twelve","endLine":2})).unwrap(),
        "1: row 1\n2: row 2\n"
    );
    assert!(show(
        &repo,
        json!({"op":"show","rev":"HEAD:twelve","startLine":13})
    )
    .is_err());
    assert!(show(
        &repo,
        json!({"op":"show","rev":"HEAD:twelve","startLine":5,"endLine":4})
    )
    .is_err());
    let diff_without_range = execute(
        repo.path(),
        "git_history",
        &json!({"op":"diff","from":"HEAD~1","to":"HEAD","startLine":2}),
    )
    .unwrap();
    assert_eq!(
        notice_and_body(&repo, &diff_without_range)
            .0
            .first()
            .copied(),
        Some("startLine and endLine only apply to one file; this is the whole change.")
    );
    assert!(
        diff_without_range.contains("+row 3"),
        "{diff_without_range}"
    );

    // A file far larger than the output cap can still be paged to its end.
    let large: String = (1..=6000).map(|n| format!("line number {n}\n")).collect();
    assert!(large.len() > crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
    commit(&repo, &[("large", Some(&large))], "large");
    let (full, pages) = collect_pages(
        repo.path(),
        "git_history",
        json!({"op":"show","rev":"HEAD:large","startLine":1}),
    );
    assert!(pages > 1);
    let content = body(repo.path(), Ok(full)).unwrap();
    assert_eq!(
        content,
        (1..=6000)
            .map(|n| format!("{n:>4}: line number {n}\n"))
            .collect::<String>()
    );
    assert_eq!(
        show(
            &repo,
            json!({"op":"show","rev":"HEAD:large","startLine":5999})
        )
        .unwrap(),
        "5999: line number 5999\n6000: line number 6000\n"
    );
}
