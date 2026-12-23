use super::{err, invariant, parse_lifecycle_phase, ConsultStoreResult, LifecyclePhase};
use crate::AlfonsoCoreStore;

pub struct PartitionChildDisplay {
    pub consult_id: String,
    pub partition_id: Option<u32>,
    pub phase: LifecyclePhase,
    pub round: i64,
    pub updated_at: i64,
    pub terminal_reason: Option<String>,
    pub verdict_count: i64,
}

impl AlfonsoCoreStore {
    /// Read bound child history and all-round counts without loading child bodies.
    pub fn partition_children_for_display(
        &self,
        parent_consult_id: &str,
    ) -> ConsultStoreResult<Vec<PartitionChildDisplay>> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(
                "SELECT c.consult_id,c.partition_id,c.phase,c.round,c.updated_at,c.terminal_reason,
                        (SELECT COUNT(*) FROM member_verdict v WHERE v.consult_id=p.child_consult_id),
                        EXISTS(SELECT 1 FROM seeded_plan_envelope e
                               WHERE e.child_consult_id=p.child_consult_id
                                 AND e.parent_consult_id=p.parent_consult_id
                                 AND e.partition_id=p.partition_id AND e.generation=p.generation)
                 FROM consult_partition p
                 LEFT JOIN consult c ON c.consult_id=p.child_consult_id
                 WHERE p.parent_consult_id=?1 AND p.child_consult_id IS NOT NULL
                 ORDER BY p.partition_id,p.generation",
            )?;
            let children = statement.query_map([parent_consult_id], |row| {
                // A missing child or mismatched seeded binding is not an unbound
                // partition. Report the incomplete list rather than dropping a row.
                let id: Option<String> = row.get(0)?;
                let bound: bool = row.get(7)?;
                let consult_id = id
                    .filter(|_| bound)
                    .ok_or_else(|| invariant("partition child binding is incomplete"))?;
                Ok(PartitionChildDisplay {
                    consult_id,
                    partition_id: row.get(1)?,
                    phase: parse_lifecycle_phase(row.get(2)?)?,
                    round: row.get(3)?,
                    updated_at: row.get(4)?,
                    terminal_reason: row.get(5)?,
                    verdict_count: row.get(6)?,
                })
            })?;
            children.collect()
        })
        .map_err(err)
    }
}
