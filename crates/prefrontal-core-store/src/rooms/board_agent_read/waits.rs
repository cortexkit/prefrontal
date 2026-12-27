use super::*;
use prefrontal_core::rooms::BoardLaneWaitTarget;
use records::{Item, ItemWaitHops, ItemWaitTarget, Lane, Wait};

mod root;

pub(super) struct LaneRender<'a> {
    conn: &'a Connection,
    agent: &'a str,
    head: Option<&'a RoomIdentity>,
    now: i64,
    delay: i64,
    last_idle: Option<i64>,
    targets: HashMap<String, ItemWaitTarget>,
    remote_waits: Option<&'a fleet_waits::Cache>,
}

impl<'a> LaneRender<'a> {
    pub(super) fn new(
        conn: &'a Connection,
        agent: &'a str,
        head: Option<&'a RoomIdentity>,
        now: i64,
        delay: i64,
    ) -> rusqlite::Result<Self> {
        let last_idle = head
            .map(|head| board_last_idle_transition(conn, &head.session_id))
            .transpose()?
            .flatten();
        Ok(Self {
            conn,
            agent,
            head,
            now,
            delay,
            last_idle,
            targets: HashMap::new(),
            remote_waits: None,
        })
    }

    pub(super) fn with_remote_waits(mut self, cache: &'a fleet_waits::Cache) -> Self {
        self.remote_waits = Some(cache);
        self
    }

    pub(super) fn lane(&mut self, lane: &Lane) -> rusqlite::Result<BoardLaneBlock> {
        let mut attached = Vec::new();
        for id in records::list_attachments(self.conn, self.agent, &lane.id)? {
            if let Some(attachment) = resolve_lane_attachment(self.conn, &id)? {
                attached.push(attachment);
            }
        }
        Ok(BoardLaneBlock {
            id: lane.id.clone(),
            title: lane.title.clone(),
            status: lane.status.clone(),
            updated_at_ms: lane.updated_at,
            items: self.items(lane)?,
            attached,
        })
    }

    pub(super) fn items(&mut self, lane: &Lane) -> rusqlite::Result<Vec<BoardLaneItem>> {
        let items = if lane.retired_at.is_some() {
            records::list_items(self.conn, self.agent, &lane.id)?
        } else {
            records::list_live_items(self.conn, self.agent, &lane.id)?
        };
        items.into_iter().map(|item| self.item(item)).collect()
    }

    pub(super) fn item(&mut self, item: Item) -> rusqlite::Result<BoardLaneItem> {
        let (resolved, via, hops) = self.display_wait(&item)?;
        let limited = hops.is_none();
        let wait = if let Some(wait) = resolved {
            let conn = self.conn;
            let agent = self.agent;
            let decoration = resolve_lane_ref_with(
                conn,
                self.head,
                wait.reference.as_deref(),
                |id| self.item_ref(id),
                |id| flow_wait::validate_agent_ref(conn, agent, id),
            )?;
            let mut wait = project_wait(wait, via, decoration, self.last_idle, self.now);
            // A pending ask the owner can't open is a wait it can neither see
            // through nor follow up; readers such as board tidy treat it as ended.
            // Without a known head session there is nothing to compare, so the
            // flag stays off.
            if let (BoardLaneRefState::Pending, Some(head), Some(ask)) = (
                wait.ref_state,
                self.head,
                wait.r#ref.as_deref().and_then(|r| r.strip_prefix("ask:")),
            ) {
                wait.ref_unreadable =
                    crate::ask::ask_visible_to_head(conn, ask, &head.session_id, agent)?
                        == Some(false);
            }
            if let Some(link) = wait.r#ref.as_deref().and_then(|r| r.strip_prefix("item:")) {
                if let ItemWaitTarget::Present(target) = self.target(link)? {
                    let owner = link.split_once('/').map_or("", |(owner, _)| owner);
                    let eta = board_eta::agent_item_eta(
                        conn,
                        owner,
                        &target,
                        limited,
                        self.delay,
                        |id| self.target(id),
                    )?;
                    wait.target_item = Some(BoardLaneWaitTarget {
                        state: target.state,
                        eta_ms: eta.map(|(ms, _)| ms),
                    });
                }
            }
            if let Some(hops) = hops.filter(|_| wait.ref_state == BoardLaneRefState::Pending) {
                wait.root = self.wait_root(&wait, hops)?;
            }
            Some(wait)
        } else {
            None
        };
        let eta =
            board_eta::agent_item_eta(self.conn, self.agent, &item, limited, self.delay, |id| {
                self.target(id)
            })?;
        Ok(BoardLaneItem {
            id: item.id,
            text: item.text,
            state: item.state,
            wait,
            eta_ms: eta.map(|(ms, _)| ms),
            eta_source: eta.map(|(_, source)| source),
            eta_pushback_count: (item.eta_pushback_count != 0).then_some(item.eta_pushback_count),
            changed_at_ms: Some(item.changed_at),
            content_changed_at_ms: Some(item.content_changed_at.unwrap_or(item.changed_at)),
            follow_up: item.follow_up,
            note_ref: item.note_ref,
        })
    }

    fn target(&mut self, id: &str) -> rusqlite::Result<ItemWaitTarget> {
        use std::collections::hash_map::Entry;
        let target = match self.targets.entry(id.to_owned()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(records::resolve_item_wait(self.conn, id)?),
        };
        Ok(target.clone())
    }

    pub(super) fn item_ref(&mut self, id: &str) -> rusqlite::Result<RefDecoration> {
        if let Some(cache) = self.remote_waits {
            if let Some(remote) = fleet_waits::cached_ref(cache, self.conn, id)? {
                return Ok(remote);
            }
        }
        Ok(fleet_waits::BoardItem::from_target(self.target(id)?).decoration(id))
    }

    // A path through our own blocked items can show the final blocker in
    // place of the first hop. A partial path keeps the original wait.
    fn display_wait(
        &mut self,
        item: &Item,
    ) -> rusqlite::Result<(Option<Wait>, Option<BoardLaneWaitVia>, Option<ItemWaitHops>)> {
        let original = || (item.wait.clone(), None, Some(ItemWaitHops::default()));
        if item.state != BoardLaneItemState::Blocked {
            return Ok(original());
        }
        let mut target: Option<Arc<Item>> = None;
        let mut via = None;
        let mut hops = ItemWaitHops::default();
        loop {
            let current = target.as_deref().unwrap_or(item);
            let Some(reference) = current
                .wait
                .as_ref()
                .and_then(|wait| wait.reference.as_deref())
            else {
                return Ok(original());
            };
            let Some(link) = reference.strip_prefix("item:") else {
                return Ok((current.wait.clone(), via, Some(hops)));
            };
            let Some((owner, id)) = link.split_once('/') else {
                return Ok((current.wait.clone(), via, Some(hops)));
            };
            if owner != self.agent {
                return Ok((current.wait.clone(), via, Some(hops)));
            }
            if hops.len() >= 8 || !hops.follow(link) {
                return Ok((item.wait.clone(), None, None));
            }
            let ItemWaitTarget::Present(next) = self.target(link)? else {
                return Ok(original());
            };
            if next.retired_at.is_some() || next.state != BoardLaneItemState::Blocked {
                return Ok(original());
            }
            via.get_or_insert_with(|| BoardLaneWaitVia {
                item_id: id.into(),
                text: next.text.clone(),
            });
            target = Some(next);
        }
    }
}

pub(in crate::rooms) fn present_item_ref(
    id: &str,
    state: BoardLaneItemState,
    changed_at: i64,
    retired_at: Option<i64>,
) -> RefDecoration {
    if state == BoardLaneItemState::Done {
        return item_ref_decoration(id, Some(changed_at));
    }
    RefDecoration {
        target_item_state: retired_at.map(|_| state),
        ..item_ref_decoration(id, retired_at)
    }
}

pub(in crate::rooms) fn project_wait(
    mut wait: Wait,
    via: Option<BoardLaneWaitVia>,
    mut decoration: RefDecoration,
    last_idle_transition_ms: Option<i64>,
    now: i64,
) -> BoardLaneWait {
    // External events have no tracked completion: stale metadata cannot end their waits.
    if wait
        .reference
        .as_deref()
        .is_some_and(|r| r.starts_with("external:"))
    {
        wait.resolution = None;
        wait.resolution_note = None;
        wait.declined_by = None;
        wait.declined_at = None;
        wait.declined_reason = None;
    } else if decoration.target_item_state.is_some() {
        wait.resolution = Some("ended_without_resolving".into());
        wait.resolution_note = None;
    } else {
        if let Some(resolved_at) = wait.resolved_at.filter(|_| wait.resolution.is_some()) {
            decoration.state = BoardLaneRefState::Terminal;
            decoration.terminal_at_ms = Some(resolved_at);
        } else if wait
            .reference
            .as_deref()
            .is_some_and(|r| r.starts_with("flow:"))
            && decoration.state == BoardLaneRefState::Terminal
        {
            wait.resolution = Some("ended_without_resolving".into());
        }
        if wait.declined_by.is_some() && wait.declined_at.is_some() {
            decoration.state = BoardLaneRefState::Terminal;
            decoration.terminal_at_ms = wait.declined_at;
        }
    }
    if decoration.state == BoardLaneRefState::Terminal
        && decoration.terminal_at_ms.is_none()
        && wait
            .reference
            .as_deref()
            .is_some_and(|r| r.starts_with("ask:"))
    {
        // Retention removed the close time. Use the wait's start as a stable
        // timestamp so reminders can still tell how long it has been blocked.
        decoration.terminal_at_ms = Some(wait.since);
    }
    let rotten = decoration.state == BoardLaneRefState::Terminal
        && decoration.terminal_at_ms.is_some_and(|terminal| {
            now.saturating_sub(terminal) > BOARD_WAIT_ROT_MS
                && last_idle_transition_ms.is_some_and(|turn| turn > terminal)
        });
    BoardLaneWait {
        on: wait.on,
        via,
        root: None,
        resolution: wait.resolution,
        resolution_note: wait.resolution_note,
        declined_by: wait.declined_by,
        declined_at_ms: wait.declined_at,
        declined_reason: wait.declined_reason,
        r#ref: wait.reference,
        since_ms: wait.since,
        ref_state: decoration.state,
        ref_end: decoration.end,
        target_item_state: decoration.target_item_state,
        target_item: None,
        ref_terminal_at_ms: decoration.terminal_at_ms,
        last_idle_transition_ms,
        rotten,
        ref_unreadable: false,
        agent_id: decoration.agent_id,
        display_name: decoration.display_name,
        sender: decoration.sender,
        excerpt: decoration.excerpt,
    }
}
