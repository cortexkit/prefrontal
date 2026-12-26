//! Which recently ended consults should have a report file.

use rusqlite::params;

use crate::{inbox::CONSULT_COMPLETION, AlfonsoCoreStore, CoreStoreError};

/// The report that a consult's completion notice points its reader to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnouncedConsultReport {
    pub consult_id: String,
    pub path: String,
    /// The folder beside `path` that held the finished report when the consult
    /// ended. It belongs to the write that ended the consult, never to one that
    /// lost against it.
    pub staged: Option<String>,
}

/// The recently ended consults whose report file has to exist.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EndedConsultReports {
    /// Reports named by completion notices, oldest first.
    pub announced: Vec<AnnouncedConsultReport>,
    /// Failed spec campaigns, oldest first.
    pub failed_specs: Vec<String>,
}

impl AlfonsoCoreStore {
    /// The consults that ended since `since` and should have a report.
    pub fn ended_consult_reports_since(
        &self,
        since: i64,
    ) -> Result<EndedConsultReports, CoreStoreError> {
        self.with_read(|conn| {
            let announced = conn
                .prepare(
                    "SELECT json_extract(source_json,'$.consult_id'),
                        json_extract(source_json,'$.path'),
                        json_extract(source_json,'$.staged')
                 FROM inbox_item
                 WHERE principal='core' AND delegated_source=?1 AND created_at_ms>=?2
                   AND json_extract(source_json,'$.consult_id') IS NOT NULL
                   AND json_extract(source_json,'$.path') IS NOT NULL
                 ORDER BY insert_seq",
                )?
                .query_map(params![CONSULT_COMPLETION, since], |row| {
                    Ok(AnnouncedConsultReport {
                        consult_id: row.get(0)?,
                        path: row.get(1)?,
                        staged: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let failed_specs = conn
                .prepare(
                    "SELECT consult_id FROM consult
                 WHERE consult_kind='spec' AND phase='failed' AND updated_at>=?1
                 ORDER BY updated_at,consult_id",
                )?
                .query_map([since], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(EndedConsultReports {
                announced,
                failed_specs,
            })
        })
    }
}

#[cfg(test)]
mod tests;
