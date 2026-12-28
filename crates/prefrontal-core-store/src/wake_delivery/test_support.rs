use super::{read_fire, CreateWakeFireInput, WakeFireRow, FIRE_COLUMNS};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::params;
use std::sync::atomic::{AtomicU64, Ordering};

impl AlfonsoCoreStore {
    /// Simulate a fire left by an older installation without running a producer.
    pub fn seed_legacy_wake_for_test(
        &self,
        input: &CreateWakeFireInput,
    ) -> Result<WakeFireRow, CoreStoreError> {
        static NEXT: AtomicU64 = AtomicU64::new(0x7000_0000_0000_0000);
        let id = format!("wf_{:016x}", NEXT.fetch_add(1, Ordering::Relaxed));
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,episode_key,
                   user_prose,machine_value_json,delivery_directory,delivery_action,due_at,created_at,
                   origin_flow_id,origin_flow_version,claimed_kind,requested_action,action_cap)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
                params![id,input.agent_id,input.source_kind.as_str(),input.source_key,input.input_key,
                    input.episode_key,input.user_prose,input.machine_value.to_string(),input.delivery_directory,
                    input.delivery_action.as_str(),input.due_at,input.created_at,input.origin_flow_id,
                    input.origin_flow_version,input.claimed_kind.map(|kind|kind.as_str()),
                    input.requested_action.map(|action|action.as_str()),input.action_cap.map(|action|action.as_str())],
            )?;
            conn.query_row(&format!("SELECT {FIRE_COLUMNS} FROM wake_fire WHERE fire_id=?1"), [&id], read_fire)
        })
    }

    /// Seed the old delivery stamps together so legacy triggers see the same
    /// transition they saw when the wake queue still delivered these rows.
    pub fn stamp_legacy_wakes_for_test(
        &self,
        ids: &[String],
        effect: &str,
        hash: &str,
        at: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut changed = 0;
            for id in ids {
                changed += tx.execute(
                    "UPDATE wake_fire SET delivered_at=?2,acked_at=?2,effect_id=?3,payload_hash=?4
                    WHERE fire_id=?1 AND delivered_at IS NULL AND superseded_at IS NULL",
                    params![id, at, effect, hash],
                )?;
            }
            tx.commit()?;
            Ok(changed)
        })
    }
}
