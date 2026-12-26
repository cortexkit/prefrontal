//! Which recently ended consults should have a report file.

use rusqlite::{params, OptionalExtension};

use crate::{
    inbox::{spec_failure_notice_key, CONSULT_COMPLETION},
    AlfonsoCoreStore, CoreStoreError,
};

/// The report that a consult's completion notice points its reader to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnouncedConsultReport {
    pub consult_id: String,
    pub path: String,
    /// The folder beside `path` that held the finished report when the consult
    /// ended. It belongs to the write that ended the consult, never to one that
    /// lost against it.
    pub staged: Option<String>,
    /// The report's length when it was announced. Notices written before that was
    /// recorded have none.
    pub bytes: Option<u64>,
}

/// A failed spec campaign, with what its owner's notice says about the report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedSpecReport {
    pub campaign_id: String,
    /// Missing if no notice was filed or it named no file.
    pub path: Option<String>,
    pub bytes: Option<u64>,
}

/// The recently ended consults whose report file has to exist.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EndedConsultReports {
    /// Reports named by completion notices, oldest first.
    pub announced: Vec<AnnouncedConsultReport>,
    /// Failed spec campaigns, oldest first.
    pub failed_specs: Vec<FailedSpecReport>,
}

impl AlfonsoCoreStore {
    /// The consults that ended since `since` and should have a report.
    pub fn ended_consult_reports_since(
        &self,
        since: i64,
    ) -> Result<EndedConsultReports, CoreStoreError> {
        self.with_read(|conn| {
            // Older versions kept the path only in the payload their notice renders from.
            let announced = conn
                .prepare(
                    "SELECT json_extract(source_json,'$.consult_id'),
                        COALESCE(json_extract(source_json,'$.path'),
                            json_extract(notice_json,'$.content.template.slots.payload.path')),
                        json_extract(source_json,'$.staged'),
                        json_extract(source_json,'$.report_bytes')
                 FROM inbox_item
                 WHERE principal='core' AND delegated_source=?1 AND created_at_ms>=?2
                   AND json_extract(source_json,'$.consult_id') IS NOT NULL
                   AND COALESCE(json_extract(source_json,'$.path'),
                       json_extract(notice_json,'$.content.template.slots.payload.path')) IS NOT NULL
                 ORDER BY insert_seq",
                )?
                .query_map(params![CONSULT_COMPLETION, since], |row| {
                    Ok(AnnouncedConsultReport {
                        consult_id: row.get(0)?,
                        path: row.get(1)?,
                        staged: row.get(2)?,
                        bytes: byte_count(row.get(3)?),
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let campaigns = conn
                .prepare(
                    "SELECT consult_id FROM consult
                 WHERE consult_kind='spec' AND phase='failed' AND updated_at>=?1
                 ORDER BY updated_at,consult_id",
                )?
                .query_map([since], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            let mut notice = conn.prepare(
                "SELECT json_extract(source_json,'$.payload.path'),
                        json_extract(source_json,'$.payload.report_bytes')
                 FROM inbox_item
                 WHERE json_extract(source_json,'$.key')=?1 AND family='spec_caller_notice'
                 ORDER BY insert_seq DESC LIMIT 1",
            )?;
            let mut failed_specs = Vec::with_capacity(campaigns.len());
            for campaign_id in campaigns {
                let (path, bytes) = notice
                    .query_row([spec_failure_notice_key(&campaign_id)], |row| {
                        Ok((row.get(0)?, byte_count(row.get(1)?)))
                    })
                    .optional()?
                    .unwrap_or_default();
                failed_specs.push(FailedSpecReport {
                    campaign_id,
                    path,
                    bytes,
                });
            }
            Ok(EndedConsultReports {
                announced,
                failed_specs,
            })
        })
    }
}

fn byte_count(stored: Option<i64>) -> Option<u64> {
    stored.and_then(|bytes| u64::try_from(bytes).ok())
}

#[cfg(test)]
mod tests;
