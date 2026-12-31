use super::*;
use crate::board_records as records;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[cfg(all(test, feature = "test-support"))]
#[path = "fleet_waits_read_tests.rs"]
mod read_tests;
#[cfg(test)]
mod tests;

const CACHE_TTL: Duration = Duration::from_secs(5);
const MAX_CACHE_ENTRIES: usize = 4096;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ItemKey {
    pub owner_agent_id: String,
    pub item_id: String,
    pub box_id: Option<String>,
    pub epoch: i64,
}
prefrontal_core::held_bytes!(ItemKey {
    owner_agent_id,
    item_id,
    box_id
});

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BoardItem {
    Present {
        state: BoardLaneItemState,
        changed_at_ms: i64,
        retired_at_ms: Option<i64>,
    },
    Removed {
        at_ms: i64,
    },
    Unknown,
}
prefrontal_core::held_bytes!(serialized: BoardItem);

impl BoardItem {
    pub(super) fn from_target(target: records::ItemWaitTarget) -> Self {
        match target {
            records::ItemWaitTarget::Present(item) => Self::Present {
                state: item.state,
                changed_at_ms: item.changed_at,
                retired_at_ms: item.retired_at,
            },
            records::ItemWaitTarget::Removed(at_ms) => Self::Removed { at_ms },
            records::ItemWaitTarget::Unknown => Self::Unknown,
        }
    }

    pub(super) fn decoration(self, link: &str) -> RefDecoration {
        match self {
            Self::Present {
                state,
                changed_at_ms,
                retired_at_ms,
            } => board_agent_read::present_item_ref(link, state, changed_at_ms, retired_at_ms),
            Self::Removed { at_ms } => RefDecoration {
                end: Some(BoardLaneRefEnd::Removed),
                ..item_ref_decoration(link, Some(at_ms))
            },
            Self::Unknown => RefDecoration::unknown(),
        }
    }

    pub(super) fn can_wait_on(self) -> bool {
        matches!(
            self,
            Self::Present {
                retired_at_ms: None,
                ..
            }
        )
    }
}

// Store projections are synchronous. Runtime readers refresh before reading,
// so the SQLite transaction never spans a call to another computer.
#[derive(Default)]
pub(crate) struct Cache(Mutex<HashMap<ItemKey, CachedItem>>);

impl Cache {
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("store.fleet_board_waits", &self.0);
    }
}

struct CachedItem {
    started: Instant,
    item: Option<BoardItem>,
}
prefrontal_core::held_bytes!(CachedItem { item });

impl Cache {
    fn get(&self, key: &ItemKey) -> Option<Option<BoardItem>> {
        self.0
            .lock()
            .unwrap()
            .get(key)
            .filter(|entry| entry.started.elapsed() < CACHE_TTL)
            .map(|entry| entry.item)
    }
}

// Start from the few agents that live on another computer and seek the waits on
// their items. Starting from the waits would look up the lane and the owner of
// every blocked item, although most owners live here. An item reference is
// `item:<agent>/<item>`; '0' is the character after '/', so the range covers
// exactly one agent's items. CROSS JOIN fixes the order, because the store has
// no statistics from which SQLite could choose it.
const REMOTE_REFS: &str = "
    SELECT DISTINCT i.wait_ref, e.agent_id, e.holder_box, e.epoch
    FROM entorhinal_residence e
    CROSS JOIN board_item i INDEXED BY board_item_blocked_wait_ref
      ON i.wait_ref >= 'item:' || e.agent_id || '/' AND i.wait_ref < 'item:' || e.agent_id || '0'
    CROSS JOIN board_lane l ON l.agent=i.agent AND l.id=i.lane_id
    WHERE i.state='blocked' AND i.retired_at IS NULL AND l.retired_at IS NULL
      AND i.wait_ref IS NOT NULL AND e.status='held_elsewhere'";

pub(super) fn has_remote_refs(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!("SELECT EXISTS({REMOTE_REFS} AND i.agent=?1)"))?
        .query_row([agent], |row| row.get(0))
}

fn remote_board_waits_in(conn: &Connection, owner: Option<&str>) -> rusqlite::Result<Vec<ItemKey>> {
    let mut query = conn.prepare_cached(&format!(
        "{REMOTE_REFS} AND (?1 IS NULL OR i.agent=?1) ORDER BY i.wait_ref"
    ))?;
    let mut rows = query.query([owner])?;
    let mut keys = Vec::new();
    while let Some(row) = rows.next()? {
        let reference: String = row.get(0)?;
        if is_well_formed_item_wait_ref(&reference) {
            let (_, item) = reference[5..].split_once('/').unwrap();
            keys.push(ItemKey {
                owner_agent_id: row.get(1)?,
                item_id: item.into(),
                box_id: row.get(2)?,
                epoch: row.get(3)?,
            });
        }
    }
    Ok(keys)
}

fn remote_waits_for_owners_in(
    conn: &Connection,
    owners: &[String],
    mut after_owner: impl FnMut(&str),
) -> Vec<Result<Vec<ItemKey>, crate::CoreStoreError>> {
    owners
        .iter()
        .map(|owner| {
            let keys = remote_board_waits_in(conn, Some(owner))
                .map_err(|error| crate::CoreStoreError::new(error.to_string()));
            after_owner(owner);
            keys
        })
        .collect()
}

fn remote_key(conn: &Connection, link: &str) -> rusqlite::Result<Option<ItemKey>> {
    let Some((owner, item)) = link.split_once('/').filter(|(owner, item)| {
        !owner.is_empty()
            && !item.is_empty()
            && !item.contains('/')
            && !link.chars().any(char::is_control)
    }) else {
        return Ok(None);
    };
    conn.prepare_cached("SELECT holder_box, epoch FROM entorhinal_residence WHERE agent_id=?1 AND status='held_elsewhere'")?
        .query_row([owner], |row| Ok(ItemKey {
            owner_agent_id: owner.into(), item_id: item.into(), box_id: row.get(0)?, epoch: row.get(1)?,
        })).optional()
}

impl AlfonsoCoreStore {
    pub fn fleet_board_item(
        &self,
        owner: &str,
        item: &str,
    ) -> Result<Option<BoardItem>, crate::CoreStoreError> {
        self.with_read(|conn| {
            if !crate::entorhinal_residence::claim_held_here(conn, owner)? {
                return Ok(None);
            }
            records::resolve_item_wait(conn, &format!("{owner}/{item}"))
                .map(|target| Some(BoardItem::from_target(target)))
        })
    }

    pub fn remote_board_waits(
        &self,
        owner: Option<&str>,
    ) -> Result<Vec<ItemKey>, crate::CoreStoreError> {
        self.with_read(|conn| remote_board_waits_in(conn, owner))
    }

    /// Gather speculative fetch keys in request order from one fresh snapshot.
    /// The board reply still reads and validates its own snapshot independently.
    pub fn remote_board_waits_for_owners(
        &self,
        owners: &[String],
    ) -> Result<Vec<Result<Vec<ItemKey>, crate::CoreStoreError>>, crate::CoreStoreError> {
        self.with_read(|conn| Ok(remote_waits_for_owners_in(conn, owners, |_| {})))
    }

    pub fn remote_board_wait_key(
        &self,
        link: &str,
    ) -> Result<Option<ItemKey>, crate::CoreStoreError> {
        self.with_read(|conn| remote_key(conn, &super::item_refs::full_link(conn, link)?))
    }

    pub fn remote_board_wait_is_cached(&self, key: &ItemKey) -> bool {
        self.fleet_board_waits.get(key).is_some()
    }

    pub fn cache_remote_board_wait(&self, key: ItemKey, started: Instant, item: Option<BoardItem>) {
        let mut entries = self.fleet_board_waits.0.lock().unwrap();
        if entries.len() >= MAX_CACHE_ENTRIES {
            entries.retain(|_, entry| entry.started.elapsed() < CACHE_TTL);
        }
        if entries.len() < MAX_CACHE_ENTRIES || entries.contains_key(&key) {
            let entry = entries.entry(key).or_insert(CachedItem { started, item });
            if entry.started <= started {
                *entry = CachedItem { started, item };
            }
        }
    }
}

pub(super) fn cached_ref(
    cache: &Cache,
    conn: &Connection,
    link: &str,
) -> rusqlite::Result<Option<RefDecoration>> {
    Ok(remote_key(conn, link)?.map(|key| {
        cache
            .get(&key)
            .flatten()
            .unwrap_or(BoardItem::Unknown)
            .decoration(link)
    }))
}

/// Fresh holder replies for one board update, collected before opening its writer.
#[derive(Default)]
pub struct Admissions(HashMap<ItemKey, BoardItem>);

impl Admissions {
    pub fn insert(&mut self, key: ItemKey, item: BoardItem) {
        self.0.insert(key, item);
    }
}

#[derive(Default)]
pub(super) struct WriteAdmission<'a> {
    pub(super) fresh: Option<&'a Admissions>,
    pub(super) unchanged: bool,
}

pub(super) fn admit_wait(
    conn: &Connection,
    link: &str,
    admission: &WriteAdmission<'_>,
) -> rusqlite::Result<Option<bool>> {
    let Some(key) = remote_key(conn, link)? else {
        return Ok(None);
    };
    if admission.unchanged {
        return Ok(Some(true));
    }
    if let Some(item) = admission.fresh.and_then(|fresh| fresh.0.get(&key)) {
        return Ok(Some(item.can_wait_on()));
    }
    sql_bail(
        RoomStoreErrorCode::WaitHolderUnreachable,
        "The computer that runs the item's owner couldn't be reached, so this wait can't be checked. Try again when that computer is online.",
    )
}

pub(super) fn validate_board_wait_with_fleet(
    conn: &Connection,
    owner: &RoomIdentity,
    state: BoardLaneItemState,
    wait: Option<&LaneWaitInput>,
    allow_unchanged_pm_wait: bool,
    has_eta: bool,
    admission: fleet_waits::WriteAdmission<'_>,
) -> rusqlite::Result<()> {
    if (state == BoardLaneItemState::Blocked) != wait.is_some() {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            "only blocked items carry wait; a blocked item requires wait",
        );
    }
    let Some(wait) = wait else {
        return Ok(());
    };
    cap_chars(&wait.on, BOARD_LANE_STATUS_CAP, "wait.on")?;
    if wait.on.trim().is_empty() || wait.on.chars().any(char::is_control) {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            "wait.on must name who or what is awaited",
        );
    }
    if let Some(reference) = wait.r#ref.as_deref() {
        cap_chars(reference, 256, "wait.ref")?;
        let external = reference.starts_with("external:");
        if external && !valid_external_wait_ref(reference) {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                "external:<text> must be 1 to 120 characters, with no leading or trailing spaces and no line breaks or control characters.",
            );
        }
        if external && !has_eta {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                BOARD_EXTERNAL_WAIT_ETA_REFUSAL,
            );
        }
        if let Some(id) = reference.strip_prefix("flow:") {
            if id.is_empty()
                || reference.chars().any(char::is_control)
                || !flow_wait::validate_ref(conn, owner, id)?
            {
                return sql_bail(
                    RoomStoreErrorCode::WaitFlowNotOwned,
                    format!("{reference:?} isn't a flow that a board item can wait on. Wait on a timer or watch flow you started, one of your catalog flow copies, or a flow that has already delivered to you."),
                );
            }
        }
        let unchanged_pm_wait = allow_unchanged_pm_wait && reference.starts_with("pm:");
        if reference.starts_with("pm:") && !unchanged_pm_wait {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                "pm: waits are retired; a request you received is your own item, so add it to your board instead of waiting on it",
            );
        }
        if reference.chars().any(char::is_control) {
            return sql_bail(RoomStoreErrorCode::Validation, format!("unknown wait.ref {reference:?}; copy an existing ask:, work:, consult:, artifact:, peer:, flow:, or item:<item_id> ref from its read result (item refs must be unambiguous), or use external:<text> for an untracked event"));
        }
        let target_exists = || {
            if let Some(target) = reference.strip_prefix("item:") {
                if let Some(admitted) = fleet_waits::admit_wait(conn, target, &admission)? {
                    return Ok(admitted);
                }
            }
            board_wait_target_exists(conn, owner, reference)
        };
        if !external && !unchanged_pm_wait && !target_exists()? {
            if is_well_formed_item_wait_ref(reference) {
                return sql_bail(
                    RoomStoreErrorCode::Validation,
                    format!("wait.ref {reference:?} refers to an item that does not exist or whose lane was retired (item refs must be unambiguous)"),
                );
            }
            return sql_bail(RoomStoreErrorCode::Validation, format!("unknown wait.ref {reference:?}; copy an existing ask:, work:, consult:, artifact:, peer:, flow:, or item:<item_id> ref from its read result (item refs must be unambiguous), or use external:<text> for an untracked event"));
        }
    }
    Ok(())
}
