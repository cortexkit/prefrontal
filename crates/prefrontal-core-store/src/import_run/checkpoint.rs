use super::*;

/// Decoded checkpoints for one invocation of the import driver. The store
/// re-reads the run state and row revisions on every pass; a row's revision
/// advances with every persisted checkpoint, including operator retry.
#[derive(Default)]
pub struct ImportCheckpointCache {
    run: Option<ImportRun>,
}

impl ImportCheckpointCache {
    pub fn refresh(
        &mut self,
        store: &AlfonsoCoreStore,
        import_id: &str,
    ) -> Result<Option<&ImportRun>, CoreStoreError> {
        self.run = match self.run.take().filter(|run| run.import_id == import_id) {
            None => store.import_run(import_id)?,
            Some(run) => store.with_read(|conn| refresh_run(conn, run))?,
        };
        Ok(self.run.as_ref())
    }
}

fn refresh_run(conn: &Connection, mut run: ImportRun) -> rusqlite::Result<Option<ImportRun>> {
    let Some((state, ended_at_ms, terminal_count)) = conn
        .query_row(
            "SELECT state, ended_at_ms, terminal_count FROM import_run WHERE import_id=?1",
            [&run.import_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?
    else {
        return Ok(None);
    };
    run.state = state;
    run.ended_at_ms = ended_at_ms;
    run.terminal_count = terminal_count;

    let mut previous: BTreeMap<_, _> = std::mem::take(&mut run.rows)
        .into_iter()
        .map(|row| (row.row_id.clone(), row))
        .collect();
    let mut roster = conn.prepare_cached(
        "SELECT row_id, revision FROM import_run_row WHERE import_id=?1 ORDER BY ordinal",
    )?;
    let mut rows = roster.query([&run.import_id])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let revision: u32 = row.get(1)?;
        let checkpoint = match previous.remove(&id) {
            Some(checkpoint) if checkpoint.revision == revision => checkpoint,
            _ => {
                load_row(conn, &run.import_id, &id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?
            }
        };
        run.rows.push(checkpoint);
    }
    Ok(Some(run))
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static BODY_DECODES: std::cell::RefCell<BTreeMap<String, usize>> = const { std::cell::RefCell::new(BTreeMap::new()) };
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn count_body_decode(row_id: &str) {
    BODY_DECODES.with(|counts| *counts.borrow_mut().entry(row_id.into()).or_default() += 1);
}

impl AlfonsoCoreStore {
    #[cfg(any(test, feature = "test-support"))]
    pub fn import_body_decodes_for_test(row_id: &str) -> usize {
        BODY_DECODES.with(|counts| counts.borrow().get(row_id).copied().unwrap_or_default())
    }
}
