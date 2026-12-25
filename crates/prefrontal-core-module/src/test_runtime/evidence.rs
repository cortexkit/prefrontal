//! Evidence for consults: the parameters, a repository to gather from, and drafts.

use std::path::{Path, PathBuf};

use prefrontal_core::evidence::types::{EvidencePayload, EvidenceSource, EvidenceUnitDraft};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;

pub fn evidence_test_params(_runtime: &ManagerRuntime, repo: &Path, prompt: &str) -> Value {
    json!({
        "prompt": prompt,
        "callerKind": "primary",
        "callerSession": "parent",
        "callerProviderId": "provider",
        "callerDirectory": repo,
        "availableModels": ["mock/classifier", "mock/member"],
        "subscriptionKeys": []
    })
}

pub fn prepare_evidence_test_repo(runtime: &ManagerRuntime, name: &str) -> PathBuf {
    let repo = runtime.core_ctx.project_root.join(name);
    std::fs::create_dir_all(&repo).unwrap();
    assert!(
        !repo.join(".git").exists(),
        "fixture must not reuse a Git repository"
    );
    let git = |args: &[&str]| {
        let output = prefrontal_process::Command::git()
            .args([
                "-c",
                "user.email=evidence@example.invalid",
                "-c",
                "user.name=Evidence Test",
            ])
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["-c", "core.autocrlf=false", "init", "-q", "-b", "main"]);
    // Linked checkouts must preserve the fixture bytes used in the digest assertions.
    git(&["config", "--local", "core.autocrlf", "false"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&["add", "README.md"]);
    git(&["commit", "-q", "-m", "base"]);
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute_batch(
            "
                 
                 
                 ",
        )
        .unwrap();
    repo
}

pub fn assistant_message(text: &str) -> CanonicalMessage {
    CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".to_string(),
        parts: vec![CanonicalPart::Text {
            text: text.to_string(),
        }],
        created_at: 0,
        completed_at: None,
        seq: None,
        is_compaction: false,
        error: None,
    }
}

pub fn snippet_draft(tool: &str, head: &str, text: &str) -> EvidenceUnitDraft {
    EvidenceUnitDraft {
        payload: EvidencePayload::Snippet(prefrontal_core::evidence::types::SnippetEvidence {
            path: "src/lib.rs".to_string(),
            lang: "rust".to_string(),
            start_line: 1,
            end_line: 1,
            content_sha256: "abc123".to_string(),
            text: text.to_string(),
            file_total_lines: 0,
            complete: Some(false),
            truncated: false,
            omitted_line_ranges: Vec::new(),
            source_sha256: None,
        }),
        source: EvidenceSource {
            tool: tool.to_string(),
            args: json!({ "path": "src/lib.rs" }),
        },
        gathered_at_git_head: head.to_string(),
        supersedes: Vec::new(),
    }
}
