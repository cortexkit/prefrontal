//! Follows which mail addresses are assigned to the Fonsos of this computer.
//! The `mail` key of `entorhinal.changes` only says that something changed; a
//! notice goes out only after a complete, current answer of `mail.active`.

use std::{future::Future, sync::Arc, time::Duration};

use prefrontal_base::{bus::entorhinal_changes::Refresh, catalog_follower::CatalogConsumer};
use prefrontal_core_store::{change_feed::ChangeSubscription, mail_notice::MailAssignment};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, CatalogList};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout, Instant};

use crate::manager_runtime::ManagerRuntime;

const CAPABILITY: &str = "mail-assignments/v1";
const METHOD: &str = "mail.active";
const TIMEOUT: Duration = Duration::from_secs(5);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(300);

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct Cursor {
    agent_id: String,
    assignment_id: String,
}

#[derive(Deserialize)]
struct Row {
    agent_id: String,
    assignment_id: String,
    revision: String,
    address: String,
    source: String,
    computer_id: String,
    module_id: String,
}

impl Row {
    fn key(&self) -> (&str, &str) {
        (&self.agent_id, &self.assignment_id)
    }
}

#[derive(Deserialize)]
struct Page {
    sync_state: String,
    log_position: String,
    residence_revision: String,
    assignments: Vec<Row>,
    next_cursor: Option<Cursor>,
}

#[derive(Deserialize)]
struct Reply {
    result: Page,
}

#[derive(Debug, PartialEq, Eq)]
enum ReadError {
    Unavailable,
    NotCurrent,
    InvalidPage,
    ChangedSnapshot,
}

fn counter(text: &str) -> Result<u64, ReadError> {
    let value = text.parse::<u64>().map_err(|_| ReadError::InvalidPage)?;
    if value.to_string() != text {
        return Err(ReadError::InvalidPage);
    }
    Ok(value)
}

async fn read_all<F>(
    mut read: impl FnMut(Value) -> F,
    computer: &str,
) -> Result<Vec<MailAssignment>, ReadError>
where
    F: Future<Output = Result<Reply, ReadError>>,
{
    let mut snapshot = None;
    let mut cursor: Option<Cursor> = None;
    let mut assignments = Vec::new();
    loop {
        let params = cursor
            .as_ref()
            .map_or_else(|| json!({}), |c| json!({"cursor": c}));
        let page = read(params).await?.result;
        if page.sync_state != "current" {
            return Err(ReadError::NotCurrent);
        }
        let positions = (
            counter(&page.log_position)?,
            counter(&page.residence_revision)?,
        );
        if *snapshot.get_or_insert(positions) != positions {
            return Err(ReadError::ChangedSnapshot);
        }
        let mut last = cursor
            .as_ref()
            .map(|c| (c.agent_id.as_str(), c.assignment_id.as_str()));
        for row in &page.assignments {
            if last.is_some_and(|last| last >= row.key()) {
                return Err(ReadError::InvalidPage);
            }
            counter(&row.revision)?;
            last = Some(row.key());
        }
        if let Some(next) = &page.next_cursor {
            if page.assignments.last().map(Row::key)
                != Some((next.agent_id.as_str(), next.assignment_id.as_str()))
            {
                return Err(ReadError::InvalidPage);
            }
        }
        for row in page.assignments {
            if row.computer_id != computer {
                tracing::warn!(agent_id = %row.agent_id, assignment_id = %row.assignment_id, "ignoring Mail assignment for another computer");
                continue;
            }
            assignments.push(MailAssignment {
                agent_id: row.agent_id,
                assignment_id: row.assignment_id,
                revision: row.revision,
                address: row.address,
                source: row.source,
                module_id: row.module_id,
            });
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            return Ok(assignments);
        }
    }
}

async fn current_snapshot<F>(
    read: impl FnMut(Value) -> F,
    computer: &str,
    still_current: impl FnOnce() -> bool,
) -> Result<Vec<MailAssignment>, ReadError>
where
    F: Future<Output = Result<Reply, ReadError>>,
{
    let rows = read_all(read, computer).await?;
    // A paged read cannot admit notices after its marker or connection changed.
    if !still_current() {
        return Err(ReadError::ChangedSnapshot);
    }
    Ok(rows)
}

fn supports_assignments(catalog: &CatalogList) -> bool {
    catalog.modules.iter().any(|entry| {
        entry.module_id == "entorhinal"
            && entry
                .capabilities
                .as_ref()
                .is_some_and(|caps| caps.provides.iter().any(|tag| tag == CAPABILITY))
    })
}

async fn request(consumer: &CatalogConsumer, params: Value) -> Result<Reply, ReadError> {
    let reply = timeout(
        TIMEOUT,
        prefrontal_base::route_open::call(
            consumer,
            RouteTarget::ManagementSurface {
                module_id: "entorhinal".into(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "mail-assignments"),
            json!({"method": METHOD, "params": params})
                .to_string()
                .into_bytes(),
            CallOptions {
                timeout: TIMEOUT,
                ..Default::default()
            },
        ),
    )
    .await
    .map_err(|_| ReadError::Unavailable)?
    .map_err(|_| ReadError::Unavailable)?;
    serde_json::from_slice(&reply).map_err(|_| ReadError::Unavailable)
}

pub async fn follow(manager: Arc<ManagerRuntime>, marker: Arc<Refresh>) {
    let slot = manager.catalog_consumer();
    loop {
        if let Ok(Ok(consumer)) = timeout(
            TIMEOUT,
            crate::catalog_follower::shared_daemon_catalog_consumer(
                manager.connection_file(),
                &slot,
            ),
        )
        .await
        {
            follow_catalog(&manager, &marker, &consumer).await;
        }
        sleep(TIMEOUT).await;
    }
}

async fn follow_catalog(manager: &ManagerRuntime, marker: &Refresh, consumer: &CatalogConsumer) {
    let mut catalog_changes = consumer.catalog_changes();
    let (local_changes, local_wake) = local_head_changes(manager);
    let mut supported = false;
    let mut pending_local = false;
    let mut observed_marker = marker.revision();
    let mut due = None;
    let mut retry = FIRST_RETRY;
    loop {
        let catalog = match consumer.watched_catalog() {
            Some(catalog) => Some(catalog),
            None => timeout(TIMEOUT, consumer.catalog_list())
                .await
                .ok()
                .and_then(Result::ok),
        };
        let available = catalog
            .as_ref()
            .is_some_and(|catalog| supports_assignments(catalog));
        if available != supported {
            supported = available;
            pending_local = false;
            retry = FIRST_RETRY;
            due = supported.then(Instant::now);
            mark_unknown(manager);
        }
        if observed_marker != marker.revision() {
            observed_marker = marker.revision();
            if supported {
                mark_unknown(manager);
                if pending_local {
                    due = Some(Instant::now());
                } else {
                    due.get_or_insert_with(Instant::now);
                }
            }
        }
        if due.is_some_and(|due| due <= Instant::now()) {
            let result = read_and_apply(manager, marker, consumer, observed_marker).await;
            match result {
                Ok(pending) => {
                    pending_local = pending;
                    due = pending.then(|| Instant::now() + MAX_RETRY);
                    retry = FIRST_RETRY;
                }
                Err(error) => {
                    pending_local = false;
                    mark_unknown(manager);
                    tracing::debug!(?error, "Mail assignment view is not current");
                    due = Some(Instant::now() + retry);
                    retry = (retry * 2).min(MAX_RETRY);
                }
            }
            continue;
        }
        // A catalog without watch support can still change after an update.
        // Poll its metadata, never mail.active, while capability is absent.
        let wake = due.unwrap_or_else(|| Instant::now() + MAX_RETRY);
        tokio::select! {
            update = catalog_changes.changed() => if update.is_err() { break },
            _ = marker.wait() => {},
            _ = local_wake.notified(), if pending_local => {
                local_changes.take();
                due = Some(Instant::now());
            },
            _ = tokio::time::sleep_until(wake) => {},
        }
    }
    mark_unknown(manager);
}

fn local_head_changes(manager: &ManagerRuntime) -> (ChangeSubscription, Arc<Notify>) {
    let feed = manager.store.change_feed().subscribe(Some(&[
        "agent_identity_replica_agent",
        "agent_residence",
        "agent_runtime",
        "entorhinal_residence",
        "agent_move_incoming",
        "agent_move_tombstone",
    ]));
    let wake = Arc::new(Notify::new());
    let signal = wake.clone();
    feed.set_waker(Arc::new(move || signal.notify_one()));
    (feed, wake)
}

fn mark_unknown(manager: &ManagerRuntime) {
    if let Err(error) = manager.store.mark_mail_assignments_unknown() {
        tracing::warn!(%error, "could not hold Mail notices while assignments are unknown");
    }
}

async fn read_and_apply(
    manager: &ManagerRuntime,
    marker: &Refresh,
    consumer: &CatalogConsumer,
    marker_revision: u64,
) -> Result<bool, ReadError> {
    let computer = manager
        .ensure_local_machine_binding()
        .map_err(|_| ReadError::Unavailable)?;
    let epoch = consumer.observed_revision().0;
    let rows = current_snapshot(
        |params| request(consumer, params),
        &computer,
        || {
            marker.revision() == marker_revision
                && consumer.observed_revision().0 == epoch
                && consumer
                    .watched_catalog()
                    .is_none_or(|catalog| supports_assignments(&catalog))
        },
    )
    .await?;
    let update = manager
        .store
        .refresh_mail_assignments(&rows, crate::clock::now_ms())
        .map_err(|error| {
            tracing::warn!(%error, "could not record the current Mail assignments");
            ReadError::Unavailable
        })?;
    if update.changed {
        manager.store.wake_inbox_pass();
        for agent in update.changed_providers {
            manager.request_runner_head_recompose(&agent);
        }
    }
    Ok(update.pending_local)
}

#[cfg(test)]
mod tests;
