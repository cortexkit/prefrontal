//! Positions confirmed by the broker for the local module's readers.

use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::atomic::Ordering;

pub(crate) fn stage_rewinds(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE bus_reader_position SET rewind_after=ack_floor WHERE rewind_after IS NULL",
        [],
    )?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReaderStream {
    Peer,
    Wake,
    Event,
}

impl ReaderStream {
    pub const ALL: [Self; 3] = [Self::Peer, Self::Wake, Self::Event];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Peer => "PEER",
            Self::Wake => "WAKE",
            Self::Event => "EVENT",
        }
    }
}

impl AlfonsoCoreStore {
    pub fn set_rollback_bus_rewinds_pending(&self, pending: bool) {
        self.rollback_bus_rewinds_pending
            .store(pending, Ordering::Release);
    }

    pub fn rollback_bus_rewinds_pending(&self) -> bool {
        self.rollback_bus_rewinds_pending.load(Ordering::Acquire)
    }

    pub fn bus_reader_positions(&self) -> Result<Vec<(ReaderStream, u64)>, CoreStoreError> {
        self.read_bus_reader_positions("SELECT ack_floor FROM bus_reader_position WHERE stream=?1")
    }

    pub fn pending_bus_reader_rewinds(&self) -> Result<Vec<(ReaderStream, u64)>, CoreStoreError> {
        self.read_bus_reader_positions(
            "SELECT rewind_after FROM bus_reader_position WHERE stream=?1",
        )
    }

    fn read_bus_reader_positions(
        &self,
        sql: &str,
    ) -> Result<Vec<(ReaderStream, u64)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare(sql)?;
            let mut positions = Vec::new();
            for stream in ReaderStream::ALL {
                if let Some(position) = query
                    .query_row([stream.as_str()], |row| row.get::<_, Option<i64>>(0))
                    .optional()?
                    .flatten()
                {
                    let position =
                        u64::try_from(position).map_err(|_| rusqlite::Error::InvalidQuery)?;
                    positions.push((stream, position));
                }
            }
            Ok(positions)
        })
    }

    pub fn stage_bus_reader_rewinds(&self) -> Result<(), CoreStoreError> {
        self.with_conn(stage_rewinds)
    }

    pub fn finish_bus_reader_rewind(
        &self,
        stream: ReaderStream,
        after_seq: u64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let after_seq = i64::try_from(after_seq).map_err(|_| rusqlite::Error::InvalidQuery)?;
            conn.execute(
                "UPDATE bus_reader_position SET rewind_after=NULL WHERE stream=?1 AND rewind_after=?2",
                params![stream.as_str(), after_seq],
            )?;
            Ok(())
        })
    }

    /// Missing observations leave the saved positions alone. A rebuilt stream can report a
    /// lower position, so keep the observed floor, not the greatest sequence ever seen.
    pub fn note_bus_reader_positions(
        &self,
        positions: &[(ReaderStream, u64)],
    ) -> Result<(), CoreStoreError> {
        if positions.is_empty() {
            return Ok(());
        }
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            {
                let mut write = tx.prepare(
                    "INSERT INTO bus_reader_position(stream, ack_floor) VALUES (?1, ?2)
                     ON CONFLICT(stream) DO UPDATE SET ack_floor=excluded.ack_floor
                     WHERE excluded.ack_floor != bus_reader_position.ack_floor",
                )?;
                for (stream, position) in positions {
                    let position =
                        i64::try_from(*position).map_err(|_| rusqlite::Error::InvalidQuery)?;
                    write.execute(params![stream.as_str(), position])?;
                }
            }
            tx.commit()
        })
    }
}
