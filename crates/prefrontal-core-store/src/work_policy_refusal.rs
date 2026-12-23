//! Durable item-scoped routing evidence. The router consumes provider ids through
//! its existing exclusion-spec path; this table is not a fleet-wide route wall.

use prefrontal_core::manager::provider_policy::ProviderPolicyRefusal;
use rusqlite::params;

use crate::AlfonsoCoreStore;

impl AlfonsoCoreStore {
    pub fn record_work_policy_refusal(
        &self,
        item: &str,
        refusal: &ProviderPolicyRefusal,
    ) -> Result<(), String> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO work_item_policy_refusal
                 (work_item_id, provider, provider_code, refused_at) VALUES (?1, ?2, ?3, ?4)",
                params![
                    item,
                    refusal.provider,
                    refusal.provider_code,
                    refusal.refused_at
                ],
            )?;
            Ok(())
        })
        .map_err(|error| error.to_string())
    }

    /// The persisted exclusions survive task retention. Historical executions are
    /// read as well so a refusal recorded by an older daemon still steers a retry.
    /// This read stays side-effect-free for work(show)'s read-only connection.
    pub fn work_policy_refusals(&self, item: &str) -> Result<Vec<ProviderPolicyRefusal>, String> {
        self.with_read(|conn| {
            let mut refusals: Vec<ProviderPolicyRefusal> = {
                let mut statement = conn.prepare(
                    "SELECT provider, provider_code, refused_at FROM work_item_policy_refusal
                 WHERE work_item_id=?1 ORDER BY refused_at, provider",
                )?;
                let rows = statement.query_map([item], |row| {
                    Ok(ProviderPolicyRefusal {
                        provider: row.get(0)?,
                        provider_code: row.get(1)?,
                        refused_at: row.get(2)?,
                    })
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            // Keep the execution order used for retries: the first refusal from
            // a provider wins unless the item already has a durable record.
            let mut statement = conn.prepare_cached(
                "SELECT t.background_task_id,t.progress_json,t.task_state,t.terminal_reason,
                        t.last_error,t.model_json,t.completed_at,
                        MAX(t.time_updated,COALESCE(h.time_updated,t.time_updated))
                 FROM work_item_executions x
                 JOIN manager_task t ON t.background_task_id=x.background_task_id
                 LEFT JOIN manager_task_run_heartbeat h ON h.background_task_id=t.background_task_id
                 WHERE x.work_item_id=?1 AND x.adoption_state IS NULL
                 ORDER BY x.created_at,x.id",
            )?;
            let mut rows = statement.query([item])?;
            while let Some(row) = rows.next()? {
                let progress: Option<String> = row.get(1)?;
                let refusal = if let Some(refusal) =
                    ProviderPolicyRefusal::from_progress(progress.as_deref())
                {
                    refusal
                } else {
                    let completed_at: Option<i64> = row.get(6)?;
                    let updated_at: i64 = row.get(7)?;
                    let from_legacy = ProviderPolicyRefusal::from_legacy_task_fields(
                        row.get::<_, Option<String>>(2)?.as_deref(),
                        row.get::<_, Option<String>>(3)?.as_deref(),
                        row.get::<_, Option<String>>(4)?.as_deref(),
                        row.get::<_, Option<String>>(5)?.as_deref(),
                        completed_at.unwrap_or(updated_at),
                    );
                    let Some(mut refusal) = from_legacy else {
                        continue;
                    };
                    if completed_at.is_none() {
                        let task_id: String = row.get(0)?;
                        if let Some(retried_at) =
                            crate::mason_report_retry::task_retry_overlay_time(conn, &task_id)?
                        {
                            refusal.refused_at = refusal.refused_at.max(retried_at);
                        }
                    }
                    refusal
                };
                if !refusals.iter().any(|old| old.provider == refusal.provider) {
                    refusals.push(refusal);
                }
            }
            refusals.sort_by(|a, b| a.provider.cmp(&b.provider));
            Ok(refusals)
        })
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_prompt_policy_refusals_keep_legacy_timestamps_and_persisted_precedence() {
        let scratch = crate::ScratchDir::new("work-prompt-policy-refusals");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "work-prompt-policy-refusals",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        crate::agent_details_fixtures::seed(&store).unwrap();
        crate::agent_details_fixtures::seed_executions(&store).unwrap();
        store.with_conn(|conn| {
            conn.execute_batch(
                r#"UPDATE manager_task SET task_state='error',terminal_reason='provider_refused',
                        completed_at=NULL,model_json='"alpha/model"' WHERE background_task_id='bg_broca_first';
                 UPDATE manager_task SET progress_json='{"providerPolicyRefusal":{"provider":"zeta","providerCode":"content_filter","refusedAt":200}}'
                   WHERE background_task_id='bg_broca';
                 INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated)
                 VALUES('bg_broca_first',351) ON CONFLICT(background_task_id) DO UPDATE SET time_updated=351;"#,
            )
        }).unwrap();
        assert!(store
            .set_mason_report_retry(
                "bg_broca_first",
                "run-sid-first-2",
                290,
                &Default::default(),
                360
            )
            .unwrap());
        let mut legacy = ProviderPolicyRefusal {
            provider: "alpha".into(),
            provider_code: "content_filter".into(),
            refused_at: 360,
        };
        let typed = ProviderPolicyRefusal {
            provider: "zeta".into(),
            provider_code: "content_filter".into(),
            refused_at: 200,
        };
        let item = "wi_bg_broca";
        assert_eq!(
            store.work_policy_refusals(item).unwrap(),
            [legacy.clone(), typed.clone()]
        );

        store.with_conn(|conn| conn.execute(
            "UPDATE manager_task SET substrate_run_json=NULL WHERE background_task_id='bg_broca_first'", [],
        )).unwrap();
        let persisted = ProviderPolicyRefusal {
            refused_at: 100,
            ..typed
        };
        store.record_work_policy_refusal(item, &persisted).unwrap();
        legacy.refused_at = 351;
        assert_eq!(
            store.work_policy_refusals(item).unwrap(),
            [legacy, persisted]
        );
    }
}
