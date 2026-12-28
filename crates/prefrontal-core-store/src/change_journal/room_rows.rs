use super::*;

impl JournalWriter {
    pub(super) fn keyed_room_pass(
        &self,
        store: &AlfonsoCoreStore,
        snapshot: &StoreSnapshot<'_>,
        wake: &ChangeWake,
    ) -> Result<Option<(HashMap<String, Row>, KeyedPass)>, CoreStoreError> {
        let Some(ids) = super::room_warm::named_rooms(wake) else {
            return Ok(None);
        };
        let (old_listing, old_kinds) = {
            let state = self.lock();
            if state.app_capture.is_none() || !full_pass_recent(&state) {
                return Ok(None);
            }
            let (Some(baseline), Some(listing)) = (&state.baseline, &state.room_pass) else {
                return Ok(None);
            };
            let old_kinds: HashMap<_, _> = ids
                .iter()
                .filter_map(|id| match baseline.get(id) {
                    Some((_, JournalKey::RoomKind(kind))) => Some((id.as_str(), *kind)),
                    _ => None,
                })
                .collect();
            // An unlisted room may have arrived, or an unlisted board may
            // have displaced another owner's board. Don't infer its old kind.
            if old_kinds.len() != ids.len() {
                return Ok(None);
            }
            (Arc::clone(listing), old_kinds)
        };
        if !self.no_late_wake_beyond(store, |_| false) {
            return Ok(None);
        }
        let storage = |error: prefrontal_core::rooms::store::RoomStoreError| {
            CoreStoreError::new(error.to_string())
        };
        let selected = snapshot
            .named_room_list_fingerprints(ids)
            .map_err(storage)?;
        // A missing listed room or a kind change can change the set of board
        // representatives as well as which list contains the named room.
        if selected.len() != ids.len()
            || selected.iter().any(|room| {
                old_kinds.get(room.attribution.room_id.as_str()) != Some(&room.mode.as_str())
            })
        {
            return Ok(None);
        }
        let mut affected = ids.clone();
        let board = RoomKind::Board.as_str();
        let refresh_boards = selected.iter().any(|room| room.mode == board);
        let boards = if refresh_boards {
            let boards = snapshot.board_list_fingerprints().map_err(storage)?;
            let old_boards: BTreeSet<_> = old_listing
                .boards
                .iter()
                .map(|room| room.attribution.room_id.as_str())
                .collect();
            if boards
                .iter()
                .any(|room| !old_boards.contains(room.attribution.room_id.as_str()))
            {
                return Ok(None);
            }
            affected.extend(old_boards.into_iter().map(str::to_owned));
            boards
        } else {
            Vec::new()
        };
        let channels: Vec<_> = selected
            .into_iter()
            .filter(|room| room.mode != board)
            .collect();
        let (previous_rows, previous_prints) = {
            let state = self.lock();
            let Some(baseline) = &state.baseline else {
                return Ok(None);
            };
            (
                affected
                    .iter()
                    .filter_map(|id| baseline.get(id).map(|row| (id.clone(), row.clone())))
                    .collect(),
                affected
                    .iter()
                    .filter_map(|id| state.fingerprints.get(id).map(|print| (id.clone(), *print)))
                    .collect(),
            )
        };
        let (rows, fingerprints) = room_rows_from_fingerprints(
            snapshot,
            Some((&previous_rows, &previous_prints)),
            &channels,
            &boards,
        )?;
        let mut channels: Vec<_> = old_listing
            .channels
            .iter()
            .filter(|room| !affected.contains(&room.attribution.room_id))
            .cloned()
            .chain(channels)
            .collect();
        channels.sort_unstable_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.attribution.room_id.cmp(&b.attribution.room_id))
        });
        let boards = if refresh_boards {
            boards
        } else {
            old_listing.boards.clone()
        };
        Ok(Some((
            rows,
            KeyedPass {
                fingerprints,
                full_at: None,
                room_list: Some(Arc::new(RoomListPass { channels, boards })),
                affected: Some(affected),
            },
        )))
    }
}
