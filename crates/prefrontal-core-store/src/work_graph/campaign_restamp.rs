use super::correction_outcome::{
    closure_result, correction_result, name_refusal, CorrectionError, Stop,
};
use super::*;

pub struct CampaignRestampInput {
    pub campaign_id: String,
    pub caller_session_id: String,
    pub idempotency_key: String,
    pub merged_ref: String,
    pub notes: String,
    pub paths: CampaignRestampPaths,
}

#[derive(Default)]
pub struct CampaignRestampPaths {
    pub merged_with_changes: Option<Vec<String>>,
    pub left_out: Option<Vec<String>>,
}

pub struct CampaignRestampVerified {
    pub merged_ref: String,
    pub slice_paths: std::collections::BTreeMap<String, CampaignRestampPaths>,
}

pub struct CampaignRestampDelivery {
    pub item_id: String,
    pub declared_paths: Option<Vec<String>>,
    pub base: Option<String>,
    pub tip: Option<String>,
    /// Where this slice landed at settlement, before any restamps.
    pub settled_ref: String,
}

pub struct CampaignRestampVerification {
    pub repo_path: String,
    pub integration_ref: Option<String>,
    pub deliveries: Vec<CampaignRestampDelivery>,
}

/// Why a whole campaign can't be restamped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CampaignRestampRefusal {
    KeyRequired,
    /// `merged_ref` or the notes are missing.
    Incomplete,
    UnknownCampaign,
    NotOwner,
    NoSlices,
    OpenSlice {
        id: String,
        status: WorkItemStatus,
    },
    NoSettledDelivery {
        id: String,
    },
    /// A slice's delivery can't be told apart from its other attempts. Holds
    /// the sentence that names them.
    AmbiguousDelivery(String),
    /// Git doesn't confirm that the campaign shipped at `merged_ref`. Holds the
    /// condition that failed.
    NotVerified(String),
    /// The integration branch is gone and these slices' deliveries can't be
    /// read any more, so only a restamp of each slice remains.
    UnreadableDeliveries {
        branch: String,
        ids: Vec<String>,
    },
    /// The verification didn't name a full commit id.
    UnresolvedCommit,
    /// The owner or a slice changed between the verification and the write.
    CampaignChanged,
    /// The idempotency key already belongs to a different correction.
    KeyReused,
}

impl std::fmt::Display for CampaignRestampRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The campaign can't be restamped: ")?;
        match self {
            Self::KeyRequired => f.write_str("the call carries no idempotency key."),
            Self::Incomplete => f.write_str("merged_ref and notes are required."),
            Self::UnknownCampaign => f.write_str("no campaign has this id."),
            Self::NotOwner => f.write_str("only the Fonso that owns the campaign can do it."),
            Self::NoSlices => f.write_str("it has no slices."),
            Self::OpenSlice { id, status } => {
                write!(
                    f,
                    "slice {id} is still open ({}). Settle or cancel it first.",
                    status.as_str()
                )
            }
            Self::NoSettledDelivery { id } => write!(f, "slice {id} has no settled delivery."),
            Self::AmbiguousDelivery(text) | Self::NotVerified(text) => f.write_str(text),
            Self::UnreadableDeliveries { branch, ids } => write!(
                f,
                "the integration branch {branch} no longer exists, and the deliveries of {} can't be read any more. Restamp these slices one by one, with notes and left_out or unintegrated: true.",
                ids.join(", ")
            ),
            Self::UnresolvedCommit => f.write_str("merged_ref didn't resolve to a full commit id."),
            Self::CampaignChanged => f.write_str(
                "it changed while it was being verified. Run the restamp again.",
            ),
            Self::KeyReused => f.write_str("this idempotency key already belongs to another correction."),
        }
    }
}

pub(super) fn restamp_downstream_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
) -> rusqlite::Result<(Vec<String>, Vec<String>)> {
    let mut statement = tx.prepare(
        "WITH RECURSIVE roots(id) AS (
             SELECT ?1
             UNION
             SELECT to_id FROM work_item_deps
             WHERE from_id=?1 AND type='validates'
         ),
         downstream(id) AS (
             SELECT dep.to_id
             FROM work_item_deps dep
             JOIN roots root ON dep.from_id=root.id
             WHERE dep.type='blocks'
             UNION
             SELECT dep.to_id
             FROM work_item_deps dep
             JOIN downstream prior ON dep.from_id=prior.id
             WHERE dep.type='blocks'
         )
         SELECT downstream.id,
                EXISTS(SELECT 1 FROM work_dispatch_intent intent
                       JOIN work_items item ON item.id=intent.item_id
                       WHERE intent.item_id=downstream.id
                         AND item.status NOT IN ('done','cancelled')
                         AND intent.state IN ('launched','settled'))
         FROM downstream
         WHERE downstream.id<>?1
         ORDER BY downstream.id",
    )?;
    let rows = statement.query_map(params![item_id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
    })?;
    let mut affected_item_ids = vec![item_id.to_string()];
    let mut open_dispatched_ids = Vec::new();
    for row in rows {
        let (downstream_id, open_dispatched) = row?;
        if open_dispatched {
            open_dispatched_ids.push(downstream_id.clone());
        }
        affected_item_ids.push(downstream_id);
    }
    Ok((affected_item_ids, open_dispatched_ids))
}

pub(super) fn open_downstream_restamp_refusal(ids: &[String]) -> String {
    let ids = ids.join(", ");
    format!("Restamp refused: these items build on this one and are still open: {ids}. Restamp when they are finished. To move all slices of a finished campaign at once, call work(action=\"restamp\") with the campaign's id.")
}

pub(super) fn item_restamp_refusal(message: String) -> WorkGraphStoreError {
    if message.starts_with("Restamp refused:") {
        WorkGraphStoreError(message)
    } else {
        WorkGraphStoreError(format!("restamp refused: {message}"))
    }
}

impl AlfonsoCoreStore {
    pub fn open_campaign_restamp_slice_ids(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<String>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT id,campaign_role FROM work_items
                 WHERE campaign_id=?1 AND status NOT IN ('done','cancelled') ORDER BY id",
            )?;
            let rows = statement.query_map([campaign_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })?;
            let mut ids = Vec::new();
            for row in rows {
                let (id, role) = row?;
                if is_campaign_slice_role(role.as_deref()) {
                    ids.push(id);
                }
            }
            Ok(ids)
        })
        .map_err(err)
    }

    /// Release the read connection before Git verification, then correct the
    /// campaign atomically only if its owner and slice states still match.
    pub fn restamp_campaign(
        &self,
        input: &CampaignRestampInput,
        verify: impl FnOnce(
            &CampaignRestampVerification,
        ) -> Result<CampaignRestampVerified, CampaignRestampRefusal>,
    ) -> Result<(String, Vec<WorkStampCorrection>), CorrectionError<CampaignRestampRefusal>> {
        use CampaignRestampRefusal as Refusal;
        let key = prefrontal_core::work_graph::types::trailer_safe_idempotency_key(
            &input.idempotency_key,
        )
        .ok_or(CorrectionError::Refused(Refusal::KeyRequired))?;
        if input.notes.trim().is_empty() || input.merged_ref.trim().is_empty() {
            return Err(CorrectionError::Refused(Refusal::Incomplete));
        }
        let read = self.with_read(|connection| {
            let read = || -> Result<_, Stop<Refusal>> {
                let (owner, directory, scope, integration_ref): (Option<String>, String, String, Option<String>) = connection
                    .query_row(
                        "SELECT c.caller_session,c.caller_directory,c.resolved_scope_json,p.integration_ref
                         FROM campaign p JOIN consult c ON c.consult_id=p.campaign_id
                         WHERE p.campaign_id=?1",
                        [&input.campaign_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional()?
                    .ok_or(Stop::Refused(Refusal::UnknownCampaign))?;
                if owner.as_deref() != Some(input.caller_session_id.as_str()) {
                    return Err(Stop::Refused(Refusal::NotOwner));
                }
                let mut statement = connection.prepare(
                    "SELECT * FROM work_items WHERE campaign_id=?1 ORDER BY id",
                )?;
                let items = statement.query_map([&input.campaign_id], |row| {
                    Ok((row_to_item(row)?, row.get::<_, Option<String>>("campaign_role")?, row.get::<_, i64>("state_version")?))
                })?.collect::<rusqlite::Result<Vec<_>>>()?;
                let slices = items.into_iter().filter(|(_, role, _)| is_campaign_slice_role(role.as_deref())).collect::<Vec<_>>();
                if slices.is_empty() {
                    return Err(Stop::Refused(Refusal::NoSlices));
                }
                for (item, _, _) in &slices {
                    if !matches!(item.status, WorkItemStatus::Done | WorkItemStatus::Cancelled) {
                        return Err(Stop::Refused(Refusal::OpenSlice { id: item.id.clone(), status: item.status }));
                    }
                }
                let slice_states = slices.iter().map(|(item, _, version)| {
                    (item.id.clone(), item.status.as_str().to_owned(), *version)
                }).collect::<Vec<_>>();
                let mut deliveries = Vec::new();
                let mut stamps = Vec::new();
                for (item, _, _) in slices {
                    if item.status != WorkItemStatus::Done {
                        continue;
                    }
                    let (settled_ref, provenance) = settled_saga_stamp_conn(connection, &item.id, false)?
                        .ok_or_else(|| Stop::Refused(Refusal::NoSettledDelivery { id: item.id.clone() }))?;
                    let context = name_refusal(
                        settlement_context_conn(connection, &item.id),
                        Refusal::AmbiguousDelivery,
                    )?;
                    let declaration = context.execution_task_id.as_deref()
                        .map(|task| connection.query_row(
                            "SELECT r.result_text FROM manager_task_result r JOIN manager_task t USING(background_task_id)
                             WHERE r.background_task_id=?1 AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
                             ORDER BY r.declaration_ordinal DESC LIMIT 1",
                            [task], |row| row.get::<_, Option<String>>(0),
                        ).optional().map(Option::flatten)).transpose()?
                        .flatten().as_deref().and_then(delivery_result_value);
                    let declared_paths = declaration.as_ref()
                        .and_then(|value| value.get("changed_files").or_else(|| value.get("changedFiles")))
                        .and_then(|value| serde_json::from_value::<Vec<String>>(value.clone()).ok());
                    let base = context.execution_worktree_json.as_deref()
                        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                        .and_then(|value| value.get("baseSha").and_then(serde_json::Value::as_str).map(str::to_owned));
                    deliveries.push(CampaignRestampDelivery {
                        item_id: item.id.clone(), declared_paths, base, tip: Some(provenance.clone()),
                        settled_ref: settled_ref.clone(),
                    });
                    let own_ref: Option<String> = connection.query_row(
                        "SELECT merged_ref FROM work_items WHERE id=?1", [&item.id], |row| row.get(0),
                    )?;
                    stamps.push((item.id, own_ref.unwrap_or(settled_ref), provenance));
                }
                Ok((owner, slice_states, stamps, CampaignRestampVerification {
                    repo_path: prefrontal_core::consult::consult_repository_root(&directory, &scope),
                    integration_ref,
                    deliveries,
                }))
            };
            closure_result(read())
        });
        let (owner, slice_states, stamps, verification) = correction_result(read)?;
        let CampaignRestampVerified {
            merged_ref: resolved,
            mut slice_paths,
        } = verify(&verification).map_err(CorrectionError::Refused)?;
        if !is_full_object_sha(&resolved) {
            return Err(CorrectionError::Refused(Refusal::UnresolvedCommit));
        }
        let written = self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let run = || -> Result<(String, Vec<WorkStampCorrection>), Stop<Refusal>> {
                let current_owner = tx.query_row(
                    "SELECT c.caller_session FROM campaign p JOIN consult c ON c.consult_id=p.campaign_id
                     WHERE p.campaign_id=?1",
                    [&input.campaign_id], |row| row.get::<_, Option<String>>(0),
                ).optional()?;
                let mut statement = tx.prepare(
                    "SELECT id,status,state_version,campaign_role FROM work_items WHERE campaign_id=?1 ORDER BY id",
                )?;
                let current_slices = statement.query_map([&input.campaign_id], |row| {
                    Ok(((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?), row.get::<_, Option<String>>(3)?))
                })?.collect::<rusqlite::Result<Vec<_>>>()?
                    .into_iter().filter_map(|(state, role)| is_campaign_slice_role(role.as_deref()).then_some(state)).collect::<Vec<_>>();
                if current_owner.as_ref() != Some(&owner) || current_slices != slice_states {
                    return Err(Stop::Refused(Refusal::CampaignChanged));
                }
                let mut corrections = Vec::new();
                let now = now_ms();
                for (id, old_ref, provenance) in stamps {
                    let paths = slice_paths.remove(&id).unwrap_or_default();
                    let item_key = format!("campaign-restamp:{}:{key}:{id}", input.campaign_id);
                    let prior = tx.query_row(
                        &format!("SELECT {STAMP_CORRECTION_COLUMNS} FROM work_stamp_correction WHERE idempotency_key=?1"),
                        [&item_key], row_to_stamp_correction,
                    ).optional()?;
                    if let Some(prior) = prior {
                        if prior.new_ref.as_deref() != Some(resolved.as_str()) || prior.reason != input.notes
                            || prior.merged_with_changes != paths.merged_with_changes || prior.left_out != paths.left_out {
                            return Err(Stop::Refused(Refusal::KeyReused));
                        }
                        corrections.push(prior);
                        continue;
                    }
                    let encode = |paths: Option<Vec<String>>| {
                        paths.map(|paths| serde_json::to_string(&paths)).transpose()
                            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
                    };
                    tx.execute(
                        "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at,idempotency_key,corrected_by,merged_with_changes_json,left_out_json)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                        params![id, old_ref, resolved, input.notes, now, item_key, input.caller_session_id,
                            encode(paths.merged_with_changes)?, encode(paths.left_out)?],
                    )?;
                    let correction_id = tx.last_insert_rowid();
                    tx.execute(
                        "UPDATE work_items SET merged_ref=?1,provenance_ref=COALESCE(provenance_ref,?2),state_version=state_version+1,updated_at=?3 WHERE id=?4",
                        params![resolved, provenance, now, id],
                    )?;
                    tx.execute(
                        "UPDATE work_settlement_saga SET integrated=1 WHERE item_id=?1 AND outcome='settled' AND integrated=0",
                        [&id],
                    )?;
                    corrections.push(tx.query_row(
                        &format!("SELECT {STAMP_CORRECTION_COLUMNS} FROM work_stamp_correction WHERE correction_id=?1"),
                        [correction_id], row_to_stamp_correction,
                    )?);
                }
                Ok((resolved, corrections))
            };
            let written = closure_result(run())?;
            // Without a commit the transaction rolls back every slice.
            if written.is_ok() {
                tx.commit()?;
            }
            Ok(written)
        });
        correction_result(written)
    }
}
