use super::*;

type Fingerprints = HashMap<String, blake3::Hash>;

pub(super) fn read_ask_patch(
    snapshot: &StoreSnapshot<'_>,
    ids: BTreeSet<String>,
    previous: (&HashMap<String, Row>, &Fingerprints),
    receipts_changed: bool,
) -> Result<(HashMap<String, Row>, KeyedPass), CoreStoreError> {
    let mut asks = Vec::with_capacity(ids.len());
    for id in &ids {
        if let Some(ask) = snapshot
            .pending_ask_with_token(id)
            .map_err(|error| CoreStoreError::new(error.to_string()))?
        {
            asks.push(ask);
        }
    }
    let (rows, fingerprints) =
        ask_rows_from_tokens(snapshot, asks, Some(previous), receipts_changed)?;
    Ok((
        rows,
        KeyedPass {
            fingerprints,
            full_at: None,
            room_list: None,
            affected: Some(ids),
        },
    ))
}

pub(crate) fn resolve_review_ask_ids_in(
    conn: &rusqlite::Connection,
    reviews: &BTreeSet<String>,
) -> rusqlite::Result<Option<BTreeSet<String>>> {
    if reviews.is_empty() {
        return Ok(Some(BTreeSet::new()));
    }
    let bindings = serde_json::to_string(reviews)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let mut statement = conn.prepare_cached(&format!(
        "SELECT r.review_id, {} FROM json_each(?1) ids
           LEFT JOIN review r ON r.review_id = ids.value",
        crate::reviews::REVIEW_ASK_LINK,
    ))?;
    let asks = statement.query_map([bindings], |row| {
        Ok((
            row.get::<_, Option<String>>(0)?,
            row.get::<_, Option<String>>(1)?,
        ))
    })?;
    let mut found = BTreeSet::new();
    for ask in asks {
        let (review, ask) = ask?;
        if review.is_none() {
            return Ok(None);
        }
        found.extend(ask);
    }
    Ok(Some(found))
}

impl JournalWriter {
    pub(super) fn keyed_ask_pass(
        &self,
        store: &AlfonsoCoreStore,
        snapshot: &StoreSnapshot<'_>,
        wake: &ChangeWake,
    ) -> Result<Option<(HashMap<String, Row>, KeyedPass)>, CoreStoreError> {
        let is_receipt = |table: &str| PENDING_ASK_RECEIPT_INPUTS.contains(&table);
        let receipts_only = pending_ask_receipts_only(&wake.tables);
        if !receipts_only
            && (wake.app_ids.all
                || wake.app_ids.entities.is_empty() && wake.app_ids.reviews.is_empty()
                || !wake
                    .tables
                    .iter()
                    .all(|table| app_input_is_keyed(table) || is_receipt(table)))
        {
            return Ok(None);
        }
        {
            let state = self.lock();
            if state.app_capture.is_none() || state.baseline.is_none() || !full_pass_recent(&state)
            {
                return Ok(None);
            }
        }
        // The snapshot may also hold a commit published after the wake was
        // taken. Keep that wake owed and use the whole-set reader for this pass.
        let allowed: fn(&BTreeSet<String>) -> bool = if receipts_only {
            // All parent-session rows are about to be read again, so later
            // receipt-only writes visible to this snapshot are covered too.
            pending_ask_receipts_only
        } else {
            |_| false
        };
        if !self.no_late_wake_beyond(store, allowed) {
            return Ok(None);
        }
        let Some(mut ids) = snapshot
            .resolve_review_ask_ids(&wake.app_ids.reviews)
            .map_err(|error| CoreStoreError::new(error.to_string()))?
        else {
            return Ok(None);
        };
        ids.extend(wake.app_ids.entities.iter().cloned());
        let receipts_changed = wake.tables.iter().any(|table| is_receipt(table));
        let (old_rows, old_tokens) = {
            let state = self.lock();
            let Some(baseline) = &state.baseline else {
                return Ok(None);
            };
            if receipts_changed {
                ids.extend(
                    baseline
                        .iter()
                        .filter_map(|(id, (_, key))| has_parent_session(key).then(|| id.clone())),
                );
            }
            (
                ids.iter()
                    .filter_map(|id| baseline.get(id).map(|row| (id.clone(), row.clone())))
                    .collect(),
                ids.iter()
                    .filter_map(|id| state.fingerprints.get(id).map(|token| (id.clone(), *token)))
                    .collect(),
            )
        };
        let (rows, pass) =
            read_ask_patch(snapshot, ids, (&old_rows, &old_tokens), receipts_changed)?;
        if receipts_only && rows.len() != old_rows.len() {
            // A receipt write cannot close its ask. A departure means some
            // other input changed, so fall back to the whole-set reader.
            return Ok(None);
        }
        Ok(Some((rows, pass)))
    }

    /// Apply only the evaluated IDs. If reading a departed entity's current
    /// key fails, keep the old baseline so a retry can still emit the departure.
    /// Returns false if the partial read no longer has a baseline to patch.
    pub(super) fn record_app_patch(
        &self,
        snapshot: &StoreSnapshot<'_>,
        label: u64,
        rows: HashMap<String, Row>,
        pass: KeyedPass,
        affected: BTreeSet<String>,
        keeps: &BTreeSet<String>,
    ) -> Result<bool, CoreStoreError> {
        let mut state = self.lock();
        let Some(previous) = state.baseline.as_mut() else {
            return Ok(false);
        };
        if affected.is_empty() {
            drop(state);
            return Ok(self.journal_unchanged());
        }
        let mut changes = Vec::new();
        for id in &affected {
            match (previous.get(id), rows.get(id)) {
                (Some((before, _)), Some((after, _))) if before == after && !keeps.contains(id) => {
                }
                (Some((_, before)), Some((_, after))) => {
                    changes.push(entity_change(id, before, Some(after)));
                }
                (Some((_, before)), None) => {
                    let current = departed_key(self.op, snapshot, id)?;
                    changes.push(entity_change(id, before, current.as_ref()));
                }
                (None, Some((_, after))) => changes.push(JournalChange::Entity {
                    id: id.clone(),
                    keys: vec![after.clone()],
                }),
                (None, None) => {}
            }
        }
        for id in &affected {
            previous.remove(id);
        }
        previous.extend(rows);
        for id in &affected {
            state.fingerprints.remove(id);
        }
        state.fingerprints.extend(pass.fingerprints);
        if pass.room_list.is_some() {
            state.room_pass = pass.room_list;
        }
        changes.sort_by(|a, b| change_order(a).cmp(&change_order(b)));
        state
            .journal
            .append(label, changes, Instant::now(), &self.config);
        Ok(true)
    }
}
