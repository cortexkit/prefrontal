//! Follow local Bring results and put conflict notices in the affected heads' inboxes.

use prefrontal_base::entorhinal_sessions::request_bytes;
use prefrontal_core_store::{project_files_watch::BringConflictNotice, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::{json, Value};
use std::fmt::Write;
use std::future::Future;
use std::path::Path;
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions, SubcConsumer, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const WATCH: &str = "project_files.watch";
const SOURCES: &str = "project_files.sources";
const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(untagged)]
enum WatchFrame {
    Row(BringRow),
    Open {
        #[serde(rename = "gap")]
        _gap: bool,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BringRow {
    seq: i64,
    project_id: String,
    target_root: String,
    generation: u64,
    from: SourceComputer,
    conflicts: u64,
    at: i64,
}

#[derive(Deserialize)]
struct SourceComputer {
    name: String,
}

#[derive(Deserialize)]
struct SourcesReply {
    result: Vec<Target>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Target {
    target_root: String,
    generation: u64,
    last_bring: Option<LastBring>,
}

#[derive(Deserialize)]
struct LastBring {
    conflicts: ConflictList,
}

#[derive(Deserialize)]
struct ConflictList {
    items: Vec<ConflictPath>,
}

#[derive(Deserialize)]
struct ConflictPath {
    path: String,
    copy: String,
}

fn watch_params(store: &AlfonsoCoreStore) -> Result<Value, String> {
    match store
        .project_files_watch_cursor()
        .map_err(|error| error.to_string())?
    {
        Some(seq) => Ok(json!({"afterSeq": seq})),
        None => Ok(json!({})),
    }
}

async fn handle_frame<F>(
    store: &AlfonsoCoreStore,
    bytes: &[u8],
    sources: impl FnOnce(Value) -> F,
) -> Result<(), String>
where
    F: Future<Output = Result<Vec<u8>, CallError>>,
{
    let frame =
        serde_json::from_slice(bytes).map_err(|error| format!("invalid {WATCH} frame: {error}"))?;
    let row = match frame {
        WatchFrame::Row(row) => row,
        // A gap doesn't name the rows it left out. Use the rows Engram serves next.
        WatchFrame::Open { .. } => return Ok(()),
    };
    // Engram serves only rows after the number that the watch asked for. A row
    // at or below it means that Engram's store was restored or made anew and
    // counts from a lower number again, so every row served is the new position.
    // If its numbers pass ours while we aren't connected, the rows up to ours
    // are missed: nothing in Engram's answer tells the two stores apart.
    let text = if row.conflicts > 0 {
        let targets = match sources(json!({"projectId": row.project_id})).await {
            Ok(bytes) => {
                let reply: SourcesReply = serde_json::from_slice(&bytes)
                    .map_err(|error| format!("invalid {SOURCES} reply: {error}"))?;
                reply.result
            }
            // Engram answered that it won't name the files, for example because the
            // project is gone. Asking for this row again would get the same answer
            // and hold up every row after it, so its notice goes without the files.
            Err(CallError::Module(refusal)) => {
                tracing::warn!(code = %refusal.code, reason = %refusal.message, "Engram refused {SOURCES}");
                Vec::new()
            }
            Err(error) => return Err(error.to_string()),
        };
        let mut text = format!(
            "Files brought over from {} changed on both computers, so {} file(s) in your project folder kept your version, with the incoming copy saved beside each one.",
            row.from.name, row.conflicts
        );
        let conflicts = targets
            .into_iter()
            .find(|target| {
                target.target_root == row.target_root && target.generation == row.generation
            })
            .and_then(|target| target.last_bring)
            .map(|last_bring| last_bring.conflicts.items)
            .unwrap_or_default();
        if conflicts.is_empty() {
            text.push_str(" The list of files isn't available. Look for the copies beside your files, compare each pair and merge what you need.");
        } else {
            text.push_str(" Compare each pair and merge what you need:");
            for item in conflicts.iter().take(5) {
                let _ = write!(text, "\n{} → {}", item.path, item.copy);
            }
        }
        Some(text)
    } else {
        None
    };
    store
        .record_project_files_watch_row(
            row.seq,
            text.as_deref().map(|text| BringConflictNotice {
                project_id: &row.project_id,
                target_root: &row.target_root,
                at: row.at,
                text,
            }),
            crate::clock::now_ms(),
        )
        .map_err(|error| error.to_string())
}

pub async fn follow(store: &AlfonsoCoreStore, connection_file: &Path) {
    let mut backoff = RETRY;
    loop {
        if let Err(error) = follow_connection(store, connection_file, &mut backoff).await {
            tracing::warn!(%error, "Engram project files watch ended; reconnecting");
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

async fn follow_connection(
    store: &AlfonsoCoreStore,
    connection_file: &Path,
    backoff: &mut Duration,
) -> Result<(), String> {
    // A dropped stream can leave a cached route to the old Engram process.
    let consumer = tokio::time::timeout(
        RPC_TIMEOUT,
        SubcConsumer::connect(connection_file, Default::default()),
    )
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    let target = RouteTarget::ManagementSurface {
        module_id: "engram".into(),
    };
    let mut watch = tokio::time::timeout(
        RPC_TIMEOUT,
        prefrontal_base::route_open::subscribe(
            &consumer,
            target.clone(),
            BindIdentity::new(prefrontal_core::MODULE_ID, "project-files-watch"),
            request_bytes(WATCH, watch_params(store)?),
            SubscribeOptions::default(),
        ),
    )
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    while let Some(bytes) = watch.events().recv().await {
        handle_frame(store, &bytes, |params| async {
            prefrontal_base::route_open::call(
                &consumer,
                target.clone(),
                BindIdentity::new(prefrontal_core::MODULE_ID, "project-files-sources"),
                request_bytes(SOURCES, params),
                CallOptions {
                    timeout: RPC_TIMEOUT,
                    ..Default::default()
                },
            )
            .await
        })
        .await?;
        *backoff = RETRY;
    }
    watch.closed().await.map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
