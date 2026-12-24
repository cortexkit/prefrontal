use std::future::Future;

use prefrontal_core_store::room_hub::{HubWakeScan, RoomHubPass, WAKE_TENURE_INPUT};
use prefrontal_core_store::AlfonsoCoreStore;
use tokio::time::Instant;

use super::RoomHubChanges;
use crate::entorhinal_session_service::SessionService;

pub(super) async fn start(
    store: &AlfonsoCoreStore,
    head: impl Future<Output = Result<u64, String>>,
) -> Result<(), String> {
    if store
        .hub_room_wake_start()
        .map_err(|e| e.to_string())?
        .is_none()
    {
        store
            .hub_room_record_wake_start(head.await?)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub(super) async fn run<F>(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    head: impl Fn() -> F,
) -> Result<(), String>
where
    F: Future<Output = Result<u64, String>>,
{
    let changes = RoomHubChanges::new(store, RoomHubPass::WakeResolution);
    let gap = RoomHubChanges::WAKE_RESOLUTION_GAP;
    let mut scan = HubWakeScan::Full;
    let mut next_census = Instant::now();
    let mut cursor = String::new();
    loop {
        let pass_started = Instant::now();
        let found_work = resolve_batch(
            store,
            service,
            scan,
            &mut cursor,
            head(),
            super::super::time::now_ms(),
        )
        .await?;
        // Keep the scan type until the last page. Commits during paging may
        // make an agent behind the cursor due, so leave the wake pending.
        if !cursor.is_empty() {
            tokio::task::yield_now().await;
            continue;
        }
        let now = Instant::now();
        if scan == HubWakeScan::Full {
            next_census = now
                + if found_work {
                    gap
                } else {
                    RoomHubChanges::BACKSTOP
                };
        }
        // Keep the census deadline independent of recipient traffic. Retry
        // sooner when the previous scan found work that may still be unresolved.
        let deadline = if found_work {
            next_census.min(now + gap)
        } else {
            next_census
        };
        let wake = changes.wait_after_gap(pass_started, gap, deadline).await;
        scan = if Instant::now() >= next_census
            || wake.is_some_and(|wake| {
                wake.tables.contains(WAKE_TENURE_INPUT)
                    || wake.tables.contains("entorhinal_residence")
            }) {
            HubWakeScan::Full
        } else {
            HubWakeScan::Recipients
        };
    }
}

/// Room intake owns no residence I/O. Multiple consecutively applied posts
/// can share a fresh read before any of their recipient rows become fanout.
/// Returns whether the scan had candidates, including on earlier pages.
pub(super) async fn resolve_batch(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    scan: HubWakeScan,
    after: &mut String,
    head: impl Future<Output = Result<u64, String>>,
    now: i64,
) -> Result<bool, String> {
    const BATCH: usize = 64;
    let was_paging = !after.is_empty();
    let (agents, through) = store
        .hub_room_wake_batch(scan, after, BATCH)
        .map_err(|e| e.to_string())?;
    if agents.len() == BATCH {
        after.clone_from(agents.last().expect("batch is nonempty"));
    } else {
        after.clear();
    }
    if !agents.is_empty() {
        if let Ok(readings) =
            crate::entorhinal_residence::room_wake_readings(store, service, &agents).await
        {
            let acquisition = store
                .hub_room_acquisition_needed(&readings)
                .map_err(|e| e.to_string())?;
            let floor = if acquisition { Some(head.await?) } else { None };
            store
                .hub_room_resolve_wakes(&readings, through, floor, now)
                .map_err(|e| e.to_string())?;
            return Ok(true);
        }
    }
    store
        .hub_room_check_unresolved_wakes(now)
        .map_err(|e| e.to_string())?;
    Ok(was_paging || !agents.is_empty())
}
