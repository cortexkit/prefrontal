use super::{err, evidence_row, ConsultStoreResult, EvidenceRecord};
use crate::AlfonsoCoreStore;
use prefrontal_core::consult::types::EvidenceStatus;
use rusqlite::{params, OptionalExtension};

#[cfg(test)]
mod tests;

const ROUND_WATERMARK: &str =
    "SELECT evidence_watermark FROM panel_round WHERE consult_id=?1 AND round=?2";

const INCLUDE_COUNT: &str =
    "SELECT count(*) FROM consult_evidence WHERE consult_id=?1 AND kind IN ('include','image_include')";

const EVIDENCE_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM consult_evidence WHERE consult_id=?1)";

const EVIDENCE_STATUSES: &str = "SELECT e.unit_id,e.unit_seq,replacement.unit_seq
    FROM consult_evidence e
    LEFT JOIN consult_evidence replacement ON replacement.consult_id=e.consult_id
        AND replacement.unit_id=e.superseded_by AND replacement.unit_seq<=?2
    WHERE e.consult_id=?1 AND e.unit_seq<=?2 ORDER BY e.unit_seq";

// Text package consumers must never load the file-only image payloads.
pub(super) fn list_package(
    store: &AlfonsoCoreStore,
    consult_id: &str,
    watermark: Option<i64>,
) -> ConsultStoreResult<Vec<EvidenceRecord>> {
    #[cfg(any(test, feature = "test-support"))]
    store.verdict_basis_reads[2].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    store.with_read(|conn| {
        let max = watermark.unwrap_or(i64::MAX);
        let mut stmt = conn.prepare(
            "SELECT e.consult_id,e.unit_id,e.unit_seq,e.kind,e.unit_json,
              CASE WHEN replacement.unit_seq<=?2 THEN e.superseded_by ELSE NULL END AS superseded_by,
              e.producer_key,e.source_fingerprint,e.created_at
             FROM consult_evidence e
             LEFT JOIN consult_evidence replacement
               ON replacement.consult_id=e.consult_id AND replacement.unit_id=e.superseded_by
             WHERE e.consult_id=?1 AND e.unit_seq<=?2 AND e.kind!='image_include' ORDER BY e.unit_seq",
        )?;
        let rows = stmt.query_map(params![consult_id, max], evidence_row)?.collect();
        rows
    }).map_err(err)
}

impl AlfonsoCoreStore {
    pub fn has_consult_evidence(&self, consult_id: &str) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.prepare_cached(EVIDENCE_EXISTS)?
                .query_row([consult_id], |row| row.get(0))
        })
        .map_err(err)
    }

    /// Count all seeded include rows, even those superseded in the package view.
    pub fn count_consult_include_evidence(&self, consult_id: &str) -> ConsultStoreResult<i64> {
        self.with_read(|conn| {
            conn.prepare_cached(INCLUDE_COUNT)?
                .query_row([consult_id], |row| row.get(0))
        })
        .map_err(err)
    }

    pub fn panel_round_evidence_watermark(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Option<i64>> {
        #[cfg(any(test, feature = "test-support"))]
        self.verdict_basis_reads[0].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.with_read(|conn| {
            conn.prepare_cached(ROUND_WATERMARK)?
                .query_row(params![consult_id, round], |row| row.get(0))
                .optional()
        })
        .map_err(err)
    }

    /// Evidence visible at the seat's basis. A later replacement does not make
    /// the original unit stale for that seat.
    pub fn list_consult_evidence_statuses(
        &self,
        consult_id: &str,
        watermark: i64,
    ) -> ConsultStoreResult<Vec<EvidenceStatus>> {
        #[cfg(any(test, feature = "test-support"))]
        self.verdict_basis_reads[1].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(EVIDENCE_STATUSES)?;
            let rows = stmt
                .query_map(params![consult_id, watermark], |row| {
                    Ok(EvidenceStatus {
                        evidence_id: row.get(0)?,
                        unit_seq: row.get(1)?,
                        superseded_at: row.get(2)?,
                    })
                })?
                .collect();
            rows
        })
        .map_err(err)
    }

    /// The frozen pictures visible at `watermark`, in evidence order. `list_package`
    /// leaves them out, so whoever shows a seat its pictures has to read them here.
    pub fn list_consult_picture_evidence(
        &self,
        consult_id: &str,
        watermark: i64,
    ) -> ConsultStoreResult<Vec<EvidenceRecord>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,
                        producer_key,source_fingerprint,created_at
                 FROM consult_evidence
                 WHERE consult_id=?1 AND unit_seq<=?2 AND kind='image_include' ORDER BY unit_seq",
            )?;
            let rows = stmt
                .query_map(params![consult_id, watermark], evidence_row)?
                .collect();
            rows
        })
        .map_err(err)
    }

    /// Replay uses the last recorded include for each path, even if a later
    /// unit superseded it in the package view. The recorded digest binds its bytes.
    pub fn list_consult_include_evidence(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Vec<EvidenceRecord>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,
                        producer_key,source_fingerprint,created_at
                 FROM consult_evidence WHERE consult_id=?1 AND kind IN ('include','image_include') ORDER BY unit_seq",
            )?;
            let rows = stmt.query_map([consult_id], evidence_row)?.collect();
            rows
        })
        .map_err(err)
    }
}
