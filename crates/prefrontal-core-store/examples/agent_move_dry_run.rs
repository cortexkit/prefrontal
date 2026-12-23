//! Dry-run an agent move between two store copies: find every reason the
//! destination would refuse the import, without moving anything.
//!
//! Usage: agent_move_dry_run <SOURCE_COPY_DB> <DESTINATION_COPY_DB> <AGENT_ID>
//!
//! Make each copy with `sqlite3 -readonly <live store.db> "VACUUM INTO '<COPY_DB>'"`
//! and never point this at a live store: opening runs pending migrations, the
//! source side freezes the agent in its copy the way a move's prepare does
//! (or reuses the freeze already there), and the trial import writes a
//! throwaway copy of the destination into a new directory next to it and
//! deletes that directory afterwards. Example builds enable the crate's test
//! features, under which `AlfonsoCoreStore::open` follows an older test-only
//! migration path, so both copies are opened with the production open,
//! `AlfonsoCoreStore::open_cut_release`, as `migration_rehearsal` does.
//!
//! The source rows are read with the move's own export, decoded the way the
//! receiver decodes them, and checked against the destination with the
//! receiver's import checks, listing every refusal instead of the first.
//! Each finding prints as `table key reason`, then the count. Lines starting
//! with `#` are notes, not findings. Exits 1 when anything was found.
//!
//! Not checked here: the receiver's checkout and runner plan composition
//! (preflight, missing tool providers, an existing prepared-plan file), the
//! transfer of attachment files, runner adoption and activation, and the
//! plain-text rendering of some inbox items (their keys are unchanged).
use prefrontal_core_store::agent_move::{MoveContent, MoveFinding, MoveImport};
use prefrontal_core_store::{open_production_copy, AlfonsoCoreStore};
use std::path::{Path, PathBuf};

#[path = "support/live_stores.rs"]
mod live_stores;

const USAGE: &str = "usage: agent_move_dry_run <SOURCE_COPY_DB> <DESTINATION_COPY_DB> <AGENT_ID>";

fn copy_path(arg: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let path = Path::new(arg)
        .canonicalize()
        .map_err(|error| format!("{arg}: {error}"))?;
    if live_stores::paths().any(|live| live == path) {
        return Err(format!(
            "refusing the live store {}; dry-run on a VACUUM INTO copy",
            path.display()
        )
        .into());
    }
    Ok(path)
}

fn open(path: &str) -> Result<AlfonsoCoreStore, prefrontal_core_store::CoreStoreError> {
    open_production_copy(path, AlfonsoCoreStore::open_cut_release)
}

fn print(findings: &[MoveFinding]) {
    for finding in findings {
        println!("{} {} {}", finding.table, finding.key, finding.reason);
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [source, destination, agent] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let source = copy_path(source)?;
    let destination = copy_path(destination)?;
    if source == destination {
        return Err("the source and destination copies are the same file".into());
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;

    let source_store = open(&source.to_string_lossy())?;
    let cut = format!("{:032x}", now);
    let export = match source_store.dry_run_move_export(agent, &cut, now)? {
        Ok(export) => export,
        Err(refusal) => {
            println!("source {agent} the source refuses to export: {refusal}");
            println!("findings: 1");
            std::process::exit(1);
        }
    };
    drop(source_store);
    let header = &export.header;
    println!(
        "# source: cut {} ({}), format {}, {} rows, {} inbox items rendered as text by the real export",
        header.cut_id,
        if export.reused_freeze {
            "the agent was already frozen; reused that freeze"
        } else {
            "froze the agent in the source copy"
        },
        header.format,
        export.frames.len(),
        export.text_notices,
    );
    let content = match MoveContent::decode(header, export.frames.iter().map(Vec::as_slice)) {
        Ok(content) => content,
        Err(error) => {
            println!(
                "stream {} the receiver cannot decode the rows: {error}",
                header.cut_id
            );
            println!("findings: 1");
            std::process::exit(1);
        }
    };
    let len = export
        .frames
        .iter()
        .map(|frame| frame.len() as u64 + 8)
        .sum();
    let incoming = MoveImport {
        cut: &header.cut_id,
        len,
        digest: "agent-move-dry-run",
    };

    let destination_store = open(&destination.to_string_lossy())?;
    let checks = destination_store.dry_run_move_import(header, &content, &incoming, now)?;
    // Print the checks before the trial import, so a trial that can't run
    // still leaves every finding the checks made on screen.
    for note in &checks.notes {
        println!("# {note}");
    }
    print(&checks.findings);
    let file_name = destination
        .file_name()
        .ok_or("the destination copy has no file name")?
        .to_string_lossy();
    let trial_dir = destination.with_file_name(format!("{file_name}.agent-move-dry-run-{now}"));
    let trial = destination_store
        .dry_run_trial_import(&trial_dir, open, header, &content, &incoming, now)?;
    for note in &trial.notes {
        println!("# {note}");
    }
    print(&trial.findings);
    let count = checks.findings.len() + trial.findings.len();
    println!("findings: {count}");
    if count > 0 {
        std::process::exit(1);
    }
    Ok(())
}
