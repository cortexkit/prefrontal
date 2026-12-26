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

fn refused(condition: impl std::fmt::Display) -> WorkGraphStoreError {
    WorkGraphStoreError(format!("Campaign restamp refused: {condition}"))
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
        ) -> Result<CampaignRestampVerified, WorkGraphStoreError>,
    ) -> Result<(String, Vec<WorkStampCorrection>), WorkGraphStoreError> {
        let key = prefrontal_core::work_graph::types::trailer_safe_idempotency_key(
            &input.idempotency_key,
        )
        .ok_or_else(|| refused("idempotency key is required"))?;
        if input.notes.trim().is_empty() || input.merged_ref.trim().is_empty() {
            return Err(refused("merged_ref and notes are required"));
        }
        let (owner, slice_states, stamps, verification) = self.with_read(|connection| {
            let read = || -> Result<_, WorkGraphStoreError> {
                let (owner, directory, scope, integration_ref): (Option<String>, String, String, Option<String>) = connection
                    .query_row(
                        "SELECT c.caller_session,c.caller_directory,c.resolved_scope_json,p.integration_ref
                         FROM campaign p JOIN consult c ON c.consult_id=p.campaign_id
                         WHERE p.campaign_id=?1",
                        [&input.campaign_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional().map_err(err)?
                    .ok_or_else(|| refused("unknown campaign"))?;
                if owner.as_deref() != Some(input.caller_session_id.as_str()) {
                    return Err(refused("caller is not the campaign owner"));
                }
                let mut statement = connection.prepare(
                    "SELECT * FROM work_items WHERE campaign_id=?1 ORDER BY id",
                ).map_err(err)?;
                let items = statement.query_map([&input.campaign_id], |row| {
                    Ok((row_to_item(row)?, row.get::<_, Option<String>>("campaign_role")?, row.get::<_, i64>("state_version")?))
                }).map_err(err)?.collect::<rusqlite::Result<Vec<_>>>().map_err(err)?;
                let slices = items.into_iter().filter(|(_, role, _)| is_campaign_slice_role(role.as_deref())).collect::<Vec<_>>();
                if slices.is_empty() {
                    return Err(refused("campaign has no slices"));
                }
                for (item, _, _) in &slices {
                    if !matches!(item.status, WorkItemStatus::Done | WorkItemStatus::Cancelled) {
                        return Err(refused(format!("slice {} is still open ({})", item.id, item.status.as_str())));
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
                    let (settled_ref, provenance) = settled_saga_stamp_conn(connection, &item.id, false).map_err(err)?
                        .ok_or_else(|| refused(format!("slice {} has no settled delivery", item.id)))?;
                    let context = settlement_context_conn(connection, &item.id).map_err(err)?;
                    let declaration = context.execution_task_id.as_deref()
                        .map(|task| connection.query_row(
                            "SELECT r.result_text FROM manager_task_result r JOIN manager_task t USING(background_task_id)
                             WHERE r.background_task_id=?1 AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
                             ORDER BY r.declaration_ordinal DESC LIMIT 1",
                            [task], |row| row.get::<_, Option<String>>(0),
                        ).optional().map(Option::flatten)).transpose().map_err(err)?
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
                    ).map_err(err)?;
                    stamps.push((item.id, own_ref.unwrap_or(settled_ref), provenance));
                }
                Ok((owner, slice_states, stamps, CampaignRestampVerification {
                    repo_path: prefrontal_core::consult::consult_repository_root(&directory, &scope),
                    integration_ref,
                    deliveries,
                }))
            };
            Ok(read())
        }).map_err(err)??;
        let CampaignRestampVerified {
            merged_ref: resolved,
            mut slice_paths,
        } = verify(&verification)?;
        if !is_full_object_sha(&resolved) {
            return Err(refused("verified merged_ref is not a full commit SHA"));
        }
        let mut refusal = None;
        let result = self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let run = || -> Result<(String, Vec<WorkStampCorrection>), WorkGraphStoreError> {
                let current_owner = tx.query_row(
                    "SELECT c.caller_session FROM campaign p JOIN consult c ON c.consult_id=p.campaign_id
                     WHERE p.campaign_id=?1",
                    [&input.campaign_id], |row| row.get::<_, Option<String>>(0),
                ).optional().map_err(err)?;
                let mut statement = tx.prepare(
                    "SELECT id,status,state_version,campaign_role FROM work_items WHERE campaign_id=?1 ORDER BY id",
                ).map_err(err)?;
                let current_slices = statement.query_map([&input.campaign_id], |row| {
                    Ok(((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?), row.get::<_, Option<String>>(3)?))
                }).map_err(err)?.collect::<rusqlite::Result<Vec<_>>>().map_err(err)?
                    .into_iter().filter_map(|(state, role)| is_campaign_slice_role(role.as_deref()).then_some(state)).collect::<Vec<_>>();
                if current_owner.as_ref() != Some(&owner) || current_slices != slice_states {
                    return Err(refused("the campaign changed while it was being verified; run the restamp again"));
                }
                let mut corrections = Vec::new();
                let now = now_ms();
                for (id, old_ref, provenance) in stamps {
                    let paths = slice_paths.remove(&id).unwrap_or_default();
                    let item_key = format!("campaign-restamp:{}:{key}:{id}", input.campaign_id);
                    let prior = tx.query_row(
                        &format!("SELECT {STAMP_CORRECTION_COLUMNS} FROM work_stamp_correction WHERE idempotency_key=?1"),
                        [&item_key], row_to_stamp_correction,
                    ).optional().map_err(err)?;
                    if let Some(prior) = prior {
                        if prior.new_ref.as_deref() != Some(resolved.as_str()) || prior.reason != input.notes
                            || prior.merged_with_changes != paths.merged_with_changes || prior.left_out != paths.left_out {
                            return Err(refused("idempotency key reused with another correction"));
                        }
                        corrections.push(prior);
                        continue;
                    }
                    let encode = |paths: Option<Vec<String>>| {
                        paths.map(|paths| serde_json::to_string(&paths)).transpose().map_err(err)
                    };
                    tx.execute(
                        "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at,idempotency_key,corrected_by,merged_with_changes_json,left_out_json)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                        params![id, old_ref, resolved, input.notes, now, item_key, input.caller_session_id,
                            encode(paths.merged_with_changes)?, encode(paths.left_out)?],
                    ).map_err(err)?;
                    let correction_id = tx.last_insert_rowid();
                    tx.execute(
                        "UPDATE work_items SET merged_ref=?1,provenance_ref=COALESCE(provenance_ref,?2),state_version=state_version+1,updated_at=?3 WHERE id=?4",
                        params![resolved, provenance, now, id],
                    ).map_err(err)?;
                    tx.execute(
                        "UPDATE work_settlement_saga SET integrated=1 WHERE item_id=?1 AND outcome='settled' AND integrated=0",
                        [&id],
                    ).map_err(err)?;
                    corrections.push(tx.query_row(
                        &format!("SELECT {STAMP_CORRECTION_COLUMNS} FROM work_stamp_correction WHERE correction_id=?1"),
                        [correction_id], row_to_stamp_correction,
                    ).map_err(err)?);
                }
                Ok((resolved, corrections))
            };
            match run() {
                Ok(corrections) => { tx.commit()?; Ok(corrections) }
                Err(error) => { refusal = Some(error); Err(rusqlite::Error::QueryReturnedNoRows) }
            }
        });
        match result {
            Ok(corrections) => Ok(corrections),
            Err(error) => Err(refusal.unwrap_or_else(|| err(error))),
        }
    }
}
