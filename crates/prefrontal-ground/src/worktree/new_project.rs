//! A campaign in a project without source files runs its first slice alone. That
//! slice lays the project out; slices started beside it would each lay out their own.

use super::*;
use std::collections::HashMap;

/// Extensions of source files. A spec that cites such a file cites code.
pub const SOURCE_FILE_EXTENSIONS: &[&str] = &[
    ".rs", ".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs", ".py", ".go", ".java", ".kt", ".kts",
    ".swift", ".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".hxx", ".cs", ".fs", ".fsx",
    ".rb", ".php", ".scala", ".sc", ".sol", ".vue", ".svelte", ".lua", ".r", ".sh", ".bash",
    ".zsh", ".fish", ".pl", ".pm", ".ex", ".exs", ".erl", ".hrl", ".dart", ".zig",
];

/// More files that only an existing project has: build descriptions, and sources
/// that citations don't cover.
const PROJECT_FILE_EXTENSIONS: &[&str] = &[
    ".csproj", ".fsproj", ".sln", ".cabal", ".gradle", ".m", ".mm", ".hs", ".ml", ".clj", ".jl",
    ".nim", ".sql", ".html", ".css", ".tf", ".ipynb",
];
const PROJECT_FILE_NAMES: &[&str] = &[
    "cargo.toml",
    "package.json",
    "go.mod",
    "pyproject.toml",
    "requirements.txt",
    "pom.xml",
    "gemfile",
    "composer.json",
    "deno.json",
    "cmakelists.txt",
    "makefile",
    "meson.build",
    "dune-project",
    "stack.yaml",
    "build.bazel",
];

fn is_project_file(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    PROJECT_FILE_NAMES.contains(&name.as_str())
        || SOURCE_FILE_EXTENSIONS
            .iter()
            .chain(PROJECT_FILE_EXTENSIONS)
            .any(|extension| name.ends_with(extension))
}

/// Whether the commit holds no source file and no build file anywhere in its tree.
pub fn is_new_project(repo_path: &str, commit: &str) -> Result<bool, Refusal> {
    static VERDICTS: OnceLock<Mutex<CommitKeyedCache<bool>>> = OnceLock::new();
    let key = commit_cache_key(repo_path, &[commit]);
    if let Some(cached) = key
        .as_ref()
        .and_then(|key| CommitKeyedCache::get(&VERDICTS, key))
    {
        return Ok(cached);
    }
    let output = git_raw(
        repo_path,
        &[
            "ls-tree",
            "-r",
            "-z",
            "--full-tree",
            "--name-only",
            "--end-of-options",
            commit,
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new("git_unavailable", git_failure(&output)));
    }
    let new = !output
        .stdout
        .split(|byte| *byte == 0)
        .any(|path| is_project_file(&String::from_utf8_lossy(path)));
    if let Some(key) = key {
        CommitKeyedCache::put(&VERDICTS, key, new, 1);
    }
    Ok(new)
}

/// The slice that runs alone in each campaign whose other slices wait for it. Every
/// dispatch pass renews its campaign's entry, so a restart needs nothing stored.
static WAITS: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();

/// Record which slice (`s1`) the campaign's other slices wait for, or that none does.
pub fn set_first_slice_wait(campaign_id: &str, first: Option<&str>) {
    let mut waits = prefrontal_core::held_memory::once("worktree.first_slice_waits", &WAITS)
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    match first {
        Some(first) => waits.insert(campaign_id.to_owned(), first.to_owned()),
        None => waits.remove(campaign_id),
    };
}

/// The slice this campaign's other slices wait for because the project is new.
pub fn first_slice_wait(campaign_id: &str) -> Option<String> {
    WAITS
        .get()?
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(campaign_id)
        .cloned()
}

#[cfg(test)]
#[test]
fn any_source_or_build_file_makes_a_project_an_existing_one() {
    for path in [
        "pom.xml",
        "src/main/java/App.java",
        "services/api/setup.py",
        "App/App.csproj",
        "CMakeLists.txt",
        "lib/tasks.rb",
        "index.php",
        "mix.exs",
        "Sources/App/main.swift",
        "crates/a/Cargo.toml",
    ] {
        assert!(is_project_file(path), "{path}");
    }
    for path in [
        "README.md",
        "LICENSE",
        ".gitignore",
        "docs/plan.md",
        ".github/x.yml",
    ] {
        assert!(!is_project_file(path), "{path}");
    }
}
