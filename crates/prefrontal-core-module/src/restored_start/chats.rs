use std::{sync::Arc, time::Duration};

use prefrontal_core_module::harness_move_clients::{
    RestoreChatHead as Head, RestoreChatRunner as Runner,
};
use prefrontal_core_store::{
    restored::{RestoreAbortAnswer, RestoreChatRoute, RestoreStep, RestoredSwitch},
    runner_head::switch_harness::{app::SwitchCall, HarnessSwitch, SwitchHistory, SwitchPhase},
    AlfonsoCoreStore, CoreStoreError,
};

#[cfg(test)]
mod tests;

pub(crate) fn spawn(
    store: Arc<AlfonsoCoreStore>,
    runner: impl Runner,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut retry = tokio::time::interval(Duration::from_secs(5));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            retry.tick().await;
            match refresh(&store, &runner).await {
                Ok(false) => break,
                Ok(true) => {}
                Err(error) => tracing::warn!(%error, "restore could not reconcile chats"),
            }
        }
    })
}

async fn refresh(store: &AlfonsoCoreStore, runner: &impl Runner) -> Result<bool, CoreStoreError> {
    let Some(marker) = store
        .restored_marker()?
        .filter(|m| !m.is_done(RestoreStep::Chats))
    else {
        return Ok(false);
    };
    if !marker.is_done(RestoreStep::Machine) || !marker.is_done(RestoreStep::Residence) {
        return Ok(true);
    }
    // Neither an unanswered runner nor a missing project folder delays another chat.
    let agents = store
        .restored_chat_agents()?
        .into_iter()
        .filter(|agent| marker.fonsos.is_empty() || marker.fonsos.contains(agent))
        .collect::<Vec<_>>();
    let results = futures_util::future::join_all(agents.iter().map(|agent| {
        let run = marker.run.as_str();
        settle_agent(store, runner, run, agent)
    }))
    .await;
    let mut pending = false;
    for result in results {
        pending |= !result?;
    }
    if !pending {
        prefrontal_base::sealed_part_registration::changed();
        store.mark_restore_step_done(&marker.run, RestoreStep::Chats, crate::now_ms() as i64)?;
    }
    Ok(pending)
}

async fn settle_agent(
    store: &AlfonsoCoreStore,
    runner: &impl Runner,
    run: &str,
    agent: &str,
) -> Result<bool, CoreStoreError> {
    use prefrontal_core_store::fonso_admission::FonsoWait;
    use RestoredSwitch::*;
    let Some(marker) = store.restored_marker()?.filter(|m| m.run == run) else {
        return Ok(true);
    };
    let Some(chat) = store.restored_chat_agent(agent)? else {
        return Ok(true);
    };
    if marker.chats.agents.contains_key(agent) {
        return Ok(true);
    }
    match store.restored_fonso_residence_wait(agent)? {
        Some(FonsoWait::NotHere) => return Ok(true),
        Some(_) => return Ok(false),
        None => (),
    }
    // The usual restart driver owns cancelled rows, including their two-runner
    // cleanup. Wait only for this Fonso to get its final binding back.
    if chat.switches.iter().any(|r| r.phase == SwitchPhase::Open) {
        return Ok(false);
    }
    let mut later_sources = Vec::new();
    let mut latest = true;
    for row in &chat.switches {
        let decision = marker.chats.switches.get(&row.id).copied();
        if matches!(decision, Some(Leave | Abort)) {
            send_decision(store, runner, run, row, decision.unwrap()).await?;
            return Ok(false);
        }
        if row.phase != SwitchPhase::Committed {
            continue;
        }
        let was_latest = std::mem::replace(&mut latest, false);
        let superseded = row.destination.as_ref().is_some_and(|destination| {
            later_sources.contains(&RestoreChatRoute::from(destination))
        });
        later_sources.push(RestoreChatRoute::from(&row.source));
        if row.origin != "app" {
            continue;
        }
        let Some(destination) = row.destination.as_ref().map(RestoreChatRoute::from) else {
            continue;
        };
        let current = chat.current.as_ref() == Some(&destination);
        if decision.is_some()
            || superseded
            || (row.history == SwitchHistory::Copy && !(current && was_latest))
        {
            continue;
        }
        let Some(head) = runner.head(&destination).await else {
            return Ok(false);
        };
        let source = RestoreChatRoute::from(&row.source);
        let Some(source_head) = runner.head(&source).await else {
            return Ok(false);
        };
        let decision = match (head, source_head) {
            (Head::Present, _) if row.history == SwitchHistory::Copy => Kept,
            (Head::Present, _) => Leave,
            (Head::Unknown, Head::Present) if current => Abort,
            (Head::Unknown, Head::Unknown) if current => Missing,
            // This is a historical branch, not the Fonso's current chat.
            (Head::Unknown, _) => Kept,
        };
        if store.record_restored_switch(run, &row.id, decision, crate::now_ms() as i64)? {
            if decision == Abort {
                prefrontal_core_module::scope_owner::scope_set_changed();
                prefrontal_base::sealed_part_registration::changed();
            }
            send_decision(store, runner, run, row, decision).await?;
        }
        return Ok(false);
    }

    let Some(route) = &chat.current else {
        return store.record_restored_chat_answer(
            run,
            agent,
            None,
            RestoreAbortAnswer::NothingHeld,
            crate::now_ms() as i64,
        );
    };
    // Even if other history is inconsistent, never undo a leave this run sent
    // to the very session that the binding now names.
    if chat.switches.iter().any(|row| {
        marker.chats.switches.get(&row.id) == Some(&Left)
            && route.harness == row.source.harness
            && route.session == row.source.native_session
    }) {
        return Ok(true);
    }
    let Some(repeat) =
        store.begin_restored_chat_abort(run, agent, route, crate::now_ms() as i64)?
    else {
        return Ok(false);
    };
    let id = format!("restore:{run}:{agent}");
    let Some(mut answer) = runner.abort(route, &id, &id).await else {
        return Ok(false);
    };
    if repeat && answer == RestoreAbortAnswer::NothingHeld {
        answer = RestoreAbortAnswer::LiftedOnRetry;
    }
    store.record_restored_chat_answer(run, agent, Some(route), answer, crate::now_ms() as i64)
}

async fn send_decision(
    store: &AlfonsoCoreStore,
    runner: &impl Runner,
    run: &str,
    row: &HarnessSwitch,
    decision: RestoredSwitch,
) -> Result<(), CoreStoreError> {
    use RestoredSwitch::*;
    let id = &row.id;
    let source = RestoreChatRoute::from(&row.source);
    let result = match decision {
        Leave => {
            let key = format!("{id}:{}", SwitchCall::Leave.as_str());
            runner.leave(&source, id, &key).await.then_some(Left)
        }
        Abort => {
            let key = format!("{id}:{}", SwitchCall::AbortSource.as_str());
            runner
                .abort(&source, id, &key)
                .await
                .map(|answer| match answer {
                    RestoreAbortAnswer::SessionUnknown => Missing,
                    _ => TakenBack,
                })
        }
        _ => None,
    };
    if let Some(result) = result {
        store.record_restored_switch(run, id, result, crate::now_ms() as i64)?;
    }
    Ok(())
}
