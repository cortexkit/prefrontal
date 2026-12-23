use super::*;

pub enum CommitMapRestampStamp {
    Merged(String),
    AlreadyCurrent,
}

pub struct CommitMapRestampCandidate {
    pub id: String,
    pub state_version: i64,
    pub repo_path: String,
    pub owned: bool,
    pub stamp: CommitMapRestampStamp,
}

impl AlfonsoCoreStore {
    pub fn commit_map_restamp_candidates(
        &self,
        digest: &str,
        caller: &str,
    ) -> Result<Vec<CommitMapRestampCandidate>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut query = connection.prepare(
                "SELECT item.id,item.state_version,item.campaign_id,item.campaign_role,
                    COALESCE(item.merged_ref,saga.resolved_merged_ref),
                    COALESCE((SELECT new_ref IS NOT NULL FROM work_stamp_correction
                        WHERE item_id=item.id ORDER BY correction_id DESC LIMIT 1),saga.integrated),
                    CASE WHEN json_valid(saga.execution_worktree_json)
                         THEN json_extract(saga.execution_worktree_json,'$.repoRoot') END,
                    EXISTS(SELECT 1 FROM work_stamp_correction
                            WHERE item_id=item.id AND commit_map_sha256=?1)
                 FROM work_items item JOIN work_settlement_saga saga ON saga.rowid=(
                    SELECT rowid FROM work_settlement_saga
                    WHERE item_id=item.id AND outcome='settled' AND phase='store_completed'
                    ORDER BY created_at DESC,rowid DESC LIMIT 1)
                 WHERE item.status='done' ORDER BY item.id",
            )?;
            let corrector = SettlementCorrector::for_session(connection, caller)?;
            let mut rows = query.query([digest])?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next()? {
                let campaign: Option<String> = row.get(2)?;
                let role: Option<String> = row.get(3)?;
                if campaign.is_some() && !is_campaign_slice_role(role.as_deref()) {
                    continue;
                }
                let stamp = if row.get(7)? {
                    // A correction that cleared the merged ref has none to compare, but
                    // replaying it is still already current.
                    CommitMapRestampStamp::AlreadyCurrent
                } else if row.get(5)? {
                    CommitMapRestampStamp::Merged(row.get(4)?)
                } else {
                    continue;
                };
                let id: String = row.get(0)?;
                let repo_path = match row.get::<_, Option<String>>(6)? {
                    Some(root) => root,
                    None => settlement_context_conn(connection, &id)?.repo_path,
                };
                let owned = corrector.owns(connection, &id)?;
                candidates.push(CommitMapRestampCandidate {
                    id,
                    state_version: row.get(1)?,
                    repo_path,
                    owned,
                    stamp,
                });
            }
            Ok(candidates)
        })
        .map_err(err)
    }
}
