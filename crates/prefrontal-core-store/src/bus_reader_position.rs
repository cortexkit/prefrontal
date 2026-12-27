//! Positions confirmed by the broker for the local module's readers.

use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};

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
    pub fn bus_reader_positions(&self) -> Result<Vec<(ReaderStream, u64)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query =
                conn.prepare("SELECT ack_floor FROM bus_reader_position WHERE stream=?1")?;
            let mut positions = Vec::new();
            for stream in ReaderStream::ALL {
                if let Some(position) = query
                    .query_row([stream.as_str()], |row| row.get::<_, i64>(0))
                    .optional()?
                {
                    let position =
                        u64::try_from(position).map_err(|_| rusqlite::Error::InvalidQuery)?;
                    positions.push((stream, position));
                }
            }
            Ok(positions)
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
