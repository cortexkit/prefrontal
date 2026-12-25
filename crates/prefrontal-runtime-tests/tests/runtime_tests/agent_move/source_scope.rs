use super::*;
use prefrontal_base::scope_owner::{own_module_id, ScopeWaitError};
use prefrontal_core_store::{
    agent_move::{MoveScopeRestore, MoveScopeStamp},
    agent_registry::ResidenceState,
};

pub(super) struct ScopeAck {
    pub(super) holds: bool,
}

#[subc_client_rs::async_trait]
impl MoveScopeSync for ScopeAck {
    async fn removed(&self, _: &MoveScopeStamp) -> Result<(), ScopeWaitError> {
        Ok(())
    }

    async fn held(&self, _: &MoveScopeStamp) -> Result<(), ScopeWaitError> {
        if self.holds {
            Ok(())
        } else {
            Err(ScopeWaitError::Timeout)
        }
    }
}

fn live_stamp(rig: &Rig) -> MoveScopeStamp {
    let row = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert!(row.removed_at.is_none());
    MoveScopeStamp {
        owner_module_id: own_module_id(),
        scope_ref: row.scope_ref,
        scope_epoch: row.scope_epoch,
    }
}

async fn prepared() -> (Rig, Door, MoveScopeStamp) {
    let rig = Rig::new();
    let door = Door::default();
    rig.store.register_head_session_scope(AGENT, 10).unwrap();
    let stamp = live_stamp(&rig);
    rig.call(&door, "agent_data.prepare", &request(CUT))
        .await
        .unwrap();
    (rig, door, stamp)
}

fn export(rig: &Rig, old: &MoveScopeStamp) {
    assert!(rig
        .store
        .finish_move_export(CUT, &request(CUT), &json!({}), &old.owner_module_id, 31)
        .unwrap());
}

fn frozen(rig: &Rig) -> bool {
    rig.conn()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_move_freeze WHERE cut_id=?1)",
            [CUT],
            |r| r.get(0),
        )
        .unwrap()
}

fn stage(rig: &Rig, abandoned: bool, now: i64) -> MoveScopeStamp {
    let MoveScopeRestore::Staged(stamp) = rig
        .store
        .stage_move_scope_restore(AGENT, CUT, now, abandoned)
        .unwrap()
    else {
        panic!("expected a replacement scope");
    };
    stamp
}

#[tokio::test]
async fn export_retires_the_live_head_scope_durably_and_release_leaves_it_removed() {
    let (rig, door, old) = prepared().await;
    export(&rig, &old);
    let rig = rig.restart();
    assert_eq!(
        rig.store.unconfirmed_move_scope_removal(CUT).unwrap(),
        Some(old.clone())
    );
    assert!(frozen(&rig));
    assert_eq!(
        rig.store
            .get_agent_row(AGENT)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .state,
        ResidenceState::Live
    );

    rig.store.reconcile_session_scopes(32, 1000).unwrap();
    rig.store.register_head_session_scope(AGENT, 33).unwrap();
    assert!(!rig
        .store
        .list_live_session_scopes()
        .unwrap()
        .iter()
        .any(|row| row.scope_ref == old.scope_ref));

    rig.store.confirm_move_scope_removal(CUT, &old).unwrap();
    export(&rig, &old);
    assert!(rig
        .store
        .unconfirmed_move_scope_removal(CUT)
        .unwrap()
        .is_none());
    let release = super::release::release_request(CUT, super::release::BOX_B);
    let result = rig
        .call(&door, "agent_data.release", &release)
        .await
        .unwrap();
    assert_eq!(
        rig.call(&door, "agent_data.release", &release)
            .await
            .unwrap(),
        result
    );
    assert!(!frozen(&rig));
    rig.store.reconcile_session_scopes(34, 1000).unwrap();
    let removed = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert!(removed.removed_at.is_some());
    assert_eq!(removed.scope_epoch, old.scope_epoch);
}

#[tokio::test]
async fn abort_keeps_the_freeze_until_the_same_ref_at_a_new_epoch_is_confirmed() {
    let (rig, door, old) = prepared().await;
    export(&rig, &old);
    assert!(matches!(
        rig.store
            .stage_move_scope_restore(AGENT, CUT, 32, false)
            .unwrap(),
        MoveScopeRestore::Pending
    ));
    rig.store.confirm_move_scope_removal(CUT, &old).unwrap();
    let new = stage(&rig, false, 33);
    assert_eq!(new.owner_module_id, old.owner_module_id);
    assert_eq!(new.scope_ref, old.scope_ref);
    assert!(new.scope_epoch > old.scope_epoch);
    let rig = rig.restart();
    export(&rig, &old);
    assert_eq!(stage(&rig, false, 34), new);
    assert_eq!(live_stamp(&rig), new);

    let call = request(CUT);
    let abort = |stamp: Option<&MoveScopeStamp>| {
        rig.store
            .abort_agent_move(AGENT, CUT, &call["refs"], &call, &json!({}), 35, stamp)
            .unwrap()
    };
    assert!(!abort(None));
    assert!(!abort(Some(&old)));
    let refused = rig
        .call_with_scope_sync(&door, "agent_data.abort", &call, &ScopeAck { holds: false })
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Unavailable);
    assert!(frozen(&rig));
    assert_eq!(live_stamp(&rig), new);
    assert_eq!(
        rig.call(&door, "agent_data.abort", &call).await.unwrap(),
        json!({})
    );
    assert!(!frozen(&rig));
    assert_eq!(
        rig.call(&door, "agent_data.abort", &call).await.unwrap(),
        json!({})
    );
    assert_eq!(live_stamp(&rig), new);
}

#[tokio::test]
async fn upgraded_export_is_retired_once_and_abandonment_waits_for_the_replacement() {
    let (rig, _, old) = prepared().await;
    rig.sql("UPDATE agent_move_cut SET step='exported'");
    let rig = rig.restart();
    rig.store
        .retire_exported_move_scopes(&old.owner_module_id, 31)
        .unwrap();
    assert_eq!(
        rig.store.unconfirmed_move_scope_removal(CUT).unwrap(),
        Some(old.clone())
    );
    rig.store.confirm_move_scope_removal(CUT, &old).unwrap();
    rig.store
        .retire_exported_move_scopes(&old.owner_module_id, 32)
        .unwrap();
    assert!(rig
        .store
        .unconfirmed_move_scope_removal(CUT)
        .unwrap()
        .is_none());

    let now = 3_600_100;
    rig.sql(
        "UPDATE entorhinal_residence SET observed_at_ms=3600099, moving=0 WHERE agent_id='head'",
    );
    rig.store.set_entorhinal_residence_current(true);
    assert_eq!(
        rig.store.abandoned_move_scope_restores(now).unwrap(),
        [(CUT.into(), AGENT.into())]
    );
    let new = stage(&rig, true, now);
    assert!(rig
        .store
        .sweep_abandoned_agent_moves(now)
        .unwrap()
        .is_empty());
    assert!(frozen(&rig));
    assert_eq!(
        rig.store
            .sweep_abandoned_agent_moves_after_sync(now, &[(CUT.into(), new.clone())])
            .unwrap(),
        [(CUT.into(), AGENT.into())]
    );
    assert!(!frozen(&rig));
    assert_eq!(live_stamp(&rig), new);
}
