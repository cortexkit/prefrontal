//! Read the durable subject and owner of a Prefrontal-issued scope.

use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct ScopedWork {
    pub subject: ScopeSubject,
    pub head: Option<OwningHead>,
    pub ended: bool,
}

pub struct OwningHead {
    pub agent_id: String,
    pub name: String,
}

pub enum ScopeSubject {
    Head,
    Mason {
        task_id: String,
        work_item_id: Option<String>,
    },
    Sidekick {
        request_id: Option<String>,
        module_id: Option<String>,
    },
    Seat {
        consult_id: Option<String>,
        kind: String,
        attempt: Option<(String, String)>,
    },
}

impl AlfonsoCoreStore {
    pub fn scoped_work(
        &self,
        scope_ref: &str,
        cutoff: i64,
    ) -> Result<Option<ScopedWork>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                include_str!("worker_describe.sql"),
                params![scope_ref, cutoff],
                |row| {
                    let head = row
                        .get::<_, Option<String>>(1)?
                        .map(|agent_id| {
                            Ok::<_, rusqlite::Error>(OwningHead {
                                agent_id,
                                name: row.get(2)?,
                            })
                        })
                        .transpose()?;
                    let subject = if row.get::<_, String>(0)? == "head" {
                        ScopeSubject::Head
                    } else if let Some(task_id) = row.get(4)? {
                        ScopeSubject::Mason {
                            task_id,
                            work_item_id: row.get(5)?,
                        }
                    } else if row.get::<_, bool>(6)? {
                        ScopeSubject::Sidekick {
                            request_id: row.get(7)?,
                            module_id: row.get(8)?,
                        }
                    } else {
                        ScopeSubject::Seat {
                            consult_id: row.get(9)?,
                            kind: row.get(10)?,
                            attempt: row.get::<_, Option<String>>(11)?.zip(row.get(12)?),
                        }
                    };
                    Ok(ScopedWork {
                        subject,
                        head,
                        ended: row.get(3)?,
                    })
                },
            )
            .optional()
        })
    }
}
