//! Deterministic rows for `work.graph`: a live consult, a finished split consult,
//! multi-round consults and spec campaigns, a retried gather, a round-capped
//! campaign, and slices with a relaunched mason. Shared by
//! handler tests and served vectors.

use rusqlite::{params, Connection};

use crate::entorhinal_session_sync::EphemeralSessionKind;
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Seed a consult row and its spec campaign row for focused store tests.
/// No experiment-approval or acquired-machine records are written.
#[cfg(any(test, feature = "test-support"))]
pub mod spec_test {
    use super::*;
    use prefrontal_core::campaign::{CampaignRecord, CampaignStore};
    use prefrontal_core::consult::CreateConsultInput;

    #[derive(Clone)]
    pub struct SpecCampaignFixture {
        pub campaign_id: String,
        pub caller_kind: String,
        pub caller_session: Option<String>,
        pub caller_directory: String,
        pub prompt_json: String,
        pub resolved_scope_json: String,
        pub roster_json: String,
        pub selection_mode: String,
        pub effective_config_json: Option<String>,
        pub available_models_json: String,
        pub exclude_route_keys_json: String,
        pub subscription_keys_json: String,
        pub caller_provider_id: String,
        pub panel_context: Option<String>,
        pub caller_harness: Option<String>,
        pub caller_identity: Option<crate::ProjectIdentitySnapshot>,
    }

    pub trait SeedSpecCampaign {
        fn seed_spec_campaign(
            &self,
            input: &SpecCampaignFixture,
            now: i64,
        ) -> Result<CampaignRecord, String>;
    }

    /// Record the successful convergence verdict required by positive graph fixtures.
    /// Existing decisions are not replaced.
    pub fn record_fold_and_mint(
        store: &AlfonsoCoreStore,
        campaign_id: &str,
        now: i64,
    ) -> Result<(), String> {
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO spec_decision
                (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
                 novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
                VALUES(?1,0,0,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                       'FOLD_AND_MINT','module',?2,'test-edition-000')",
                    params![campaign_id, now],
                )?;
                Ok(())
            })
            .map_err(|error| error.to_string())
    }

    impl SeedSpecCampaign for AlfonsoCoreStore {
        fn seed_spec_campaign(
            &self,
            input: &SpecCampaignFixture,
            now: i64,
        ) -> Result<CampaignRecord, String> {
            input.seed(self, now)
        }
    }

    impl SpecCampaignFixture {
        pub fn seed(&self, store: &AlfonsoCoreStore, now: i64) -> Result<CampaignRecord, String> {
            let input = CreateConsultInput {
                consult_id: self.campaign_id.clone(),
                caller_kind: self.caller_kind.clone(),
                caller_session: self.caller_session.clone(),
                caller_directory: self.caller_directory.clone(),
                prompt_json: self.prompt_json.clone(),
                panel_context: self.panel_context.clone(),
                resolved_scope_json: self.resolved_scope_json.clone(),
                roster_json: self.roster_json.clone(),
                selection_mode: self.selection_mode.clone(),
                effective_config_json: self.effective_config_json.clone(),
                available_models_json: self.available_models_json.clone(),
                exclude_route_keys_json: self.exclude_route_keys_json.clone(),
                subscription_keys_json: self.subscription_keys_json.clone(),
                caller_provider_id: self.caller_provider_id.clone(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            };
            let identity = self
                .caller_identity
                .clone()
                .unwrap_or(crate::ProjectIdentitySnapshot {
                    origin_dir: self.caller_directory.clone(),
                    project_id: "fixture-project".into(),
                    provisional: false,
                    provisional_since: None,
                });
            store
                .create_consult_with_project_identity(&input, &identity, now)
                .map_err(|error| error.to_string())?;
            store.with_board_write_for_test(|conn| {
                conn.execute("UPDATE consult SET consult_kind='spec',caller_harness=?2 WHERE consult_id=?1",
                    params![self.campaign_id, self.caller_harness])?;
                conn.execute("INSERT INTO campaign(campaign_id,phase,created_at,updated_at)
                    VALUES(?1,'classify',?2,?2)", params![self.campaign_id,now])?;
                Ok(())
            }).map_err(|error| error.to_string())?;
            store
                .get_campaign(&self.campaign_id)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "seeded spec campaign disappeared".into())
        }
    }
}

/// Fixed clock the fixtures count from.
pub const T: i64 = 1_800_000_000_000;

pub const LIVE_CONSULT: &str = "ct_wg_live";
pub const SPLIT_CONSULT: &str = "ct_wg_split";
pub const CAMPAIGN: &str = "ct_wg_campaign";
pub const REVIVED_CAMPAIGN: &str = "ct_wg_revived";
pub const MULTI_CONSULT: &str = "ct_wg_multi_consult";
pub const MULTI_CAMPAIGN: &str = "ct_wg_multi_campaign";
pub const RETRIED_GATHER_CONSULT: &str = "ct_wg_retried_gather";
pub const CAPPED_CAMPAIGN: &str = "ct_wg_capped_campaign";
pub const REPLACED_STEPS_CAMPAIGN: &str = "ct_wg_replaced_steps";
pub const GROUPED_CAMPAIGN: &str = "ct_wg_grouped";
pub const TRUNCATED_GROUP_CAMPAIGN: &str = "ct_wg_truncated_group";

const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn consult(
    c: &Connection,
    id: &str,
    kind: &str,
    phase: &str,
    round: i64,
    prompt: &str,
    at: i64,
) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,
           resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,
           caller_project_id_provisional)
         VALUES(?1,?2,'primary','head-wg','/fixture',?3,'{}',?4,0,?5,?6,?6,'/fixture','project_fixture',0)",
        params![id, kind, serde_json::json!({ "prompt": prompt }).to_string(), phase, round, at],
    )?;
    Ok(())
}

/// One stored attempt. `variant` lands where the seat drive records it, in
/// the registry context; `error` is an error code.
#[derive(Clone, Copy)]
pub struct Attempt<'a> {
    pub consult: &'a str,
    pub kind: &'a str,
    pub phase: &'a str,
    pub round: i64,
    pub subject: &'a str,
    pub n: i64,
    pub replacement: i64,
    pub state: &'a str,
    pub created: i64,
    pub sent: Option<i64>,
    pub settled: Option<i64>,
    pub model: &'a str,
    pub variant: Option<&'a str>,
    pub error: Option<&'a str>,
    pub cause: Option<&'a str>,
}

/// The attempt id the module derives for this attempt, made filesystem-safe.
pub fn attempt_id(a: &Attempt<'_>) -> String {
    let subject: String = a
        .subject
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '-' })
        .collect();
    format!(
        "{}:{}:{}:{}:{}:{}",
        a.consult, a.phase, a.round, subject, a.n, a.replacement
    )
}

/// The runner-local session an attempt ran in, as the consult drive names it.
pub fn attempt_session(a: &Attempt<'_>) -> String {
    format!("consult-{}", attempt_id(a).replace(':', "-"))
}

fn attempt(c: &Connection, a: &Attempt<'_>) -> rusqlite::Result<String> {
    let id = attempt_id(a);
    let registry = a.variant.map(|variant| {
        serde_json::json!({"member":{"routeKey":a.model,"seatVariant":{"source":"consumer","variant":variant}}})
            .to_string()
    });
    let error = a.error.map(|code| {
        let mut error = serde_json::json!({"code":code,"message":"a long provider message the graph never shows"});
        if let Some(cause) = a.cause {
            error["cause"] = serde_json::json!(cause);
        }
        error.to_string()
    });
    c.execute(
        "INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
           payload_digest,registry_context_json,session_id,send_id,state,next_action_at,
           created_at,sent_at,settled_at,model_key,replacement_n,error_json)
         VALUES(?1,?2,?3,?4,?5,?6,?7,0,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
        params![
            id,
            a.consult,
            a.kind,
            a.phase,
            a.round,
            a.subject,
            a.n,
            DIGEST,
            registry,
            attempt_session(a),
            format!("send-{id}"),
            a.state,
            a.created + 600_000,
            a.created,
            a.sent,
            a.settled,
            a.model,
            a.replacement,
            error
        ],
    )?;
    Ok(id)
}

fn done<'a>(
    consult: &'a str,
    kind: &'a str,
    phase: &'a str,
    round: i64,
    subject: &'a str,
    at: i64,
    model: &'a str,
) -> Attempt<'a> {
    Attempt {
        consult,
        kind,
        phase,
        round,
        subject,
        n: 1,
        replacement: 0,
        state: "replied",
        created: at,
        sent: Some(at + 5),
        settled: Some(at + 90),
        model,
        variant: None,
        error: None,
        cause: None,
    }
}

fn register(store: &AlfonsoCoreStore, a: &Attempt<'_>) -> Result<(), CoreStoreError> {
    store.record_entorhinal_ephemeral_session(
        &format!("alfonso:{}", attempt_session(a)),
        EphemeralSessionKind::Consult,
        "fixture",
        a.created,
    )
}

/// A consult still running: classify and gather done, one seat answered, one
/// seat in flight, and a third seat that failed once and waits to retry.
pub fn seed_live_consult(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T;
    let k = LIVE_CONSULT;
    let gather = done(
        k,
        "verdict",
        "gather",
        -1,
        "",
        at + 200,
        "anthropic/claude-opus-5-5",
    );
    let seat0 = Attempt {
        variant: Some("xhigh"),
        ..done(
            k,
            "verdict",
            "fanout",
            0,
            "slot0:anthropic/claude-opus-5-5",
            at + 400,
            "anthropic/claude-opus-5-5",
        )
    };
    let seat1 = Attempt {
        state: "sent",
        settled: None,
        variant: Some("high"),
        ..done(
            k,
            "verdict",
            "fanout",
            0,
            "slot1:openai/gpt-6-astra",
            at + 410,
            "openai/gpt-6-astra",
        )
    };
    let seat2 = Attempt {
        state: "failed",
        error: Some("provider_refused"),
        ..done(
            k,
            "verdict",
            "fanout",
            0,
            "slot2:xai/grok-4.7",
            at + 420,
            "xai/grok-4.7",
        )
    };
    let seat2_retry = Attempt {
        n: 2,
        state: "prepared",
        sent: None,
        settled: None,
        created: at + 600,
        ..seat2
    };
    store.with_board_write_for_test(|c| {
        consult(
            c,
            k,
            "verdict",
            "fanout",
            0,
            "Is the new cache invalidation safe under concurrent writers?",
            at,
        )?;
        attempt(
            c,
            &done(
                k,
                "verdict",
                "classify",
                -1,
                "",
                at + 10,
                "openai/gpt-6-luna",
            ),
        )?;
        for a in [&gather, &seat0, &seat1, &seat2, &seat2_retry] {
            attempt(c, a)?;
        }
        Ok(())
    })?;
    for a in [&gather, &seat0, &seat1] {
        register(store, a)?;
    }
    Ok(())
}

/// A finished split consult: the parent's classify, two parts, each gathered,
/// seated and synthesized, and the parent's synthesis over both.
pub fn seed_split_consult(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 10_000;
    let k = SPLIT_CONSULT;
    let children = ["ct_wg_split_p1", "ct_wg_split_p2"];
    let mut registered = Vec::new();
    store.with_board_write_for_test(|c| {
        consult(c, k, "verdict", "classify", -1, "Review the routing config loader split by crate", at)?;
        attempt(c, &done(k, "verdict", "classify", -1, "", at + 10, "openai/gpt-6-luna"))?;
        c.execute(
            "INSERT INTO partition_planning_decision(consult_id,outcome_kind,outcome_json,outcome_digest,created_at)
             VALUES(?1,'promoted','{}',?2,?3)",
            params![k, DIGEST, at + 50],
        )?;
        for part in 1..=children.len() as i64 {
            c.execute(
                "INSERT INTO consult_partition(parent_consult_id,partition_id,generation,fence_json,fence_digest,
                   estimated_input_tokens,what_changed_json,splitter_basis,graph_coverage_basis_points,plan_digest,
                   active,created_at)
                 VALUES(?1,?2,0,'{}',?3,1000,'[]','changed_file_graph',10000,?3,1,?4)",
                params![k, part, DIGEST, at + 60 + part],
            )?;
        }
        c.execute(
            "UPDATE consult SET consult_role='partition_parent',phase='plan',phase_epoch=1 WHERE consult_id=?1",
            [k],
        )?;
        for (index, child) in children.iter().enumerate() {
            let part = index as i64 + 1;
            let base = at + 100 + part * 1000;
            c.execute(
                "INSERT INTO consult(consult_id,consult_kind,consult_role,parent_consult_id,partition_id,
                   partition_generation,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,
                   phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,
                   caller_project_id_provisional)
                 VALUES(?1,'verdict','partition_child',?2,?3,0,'primary','head-wg','/fixture','{\"prompt\":\"part\"}',
                   '{}','gather',0,-1,?4,?4,'/fixture','project_fixture',0)",
                params![child, k, part, base],
            )?;
            c.execute(
                "UPDATE consult_partition SET child_consult_id=?1 WHERE parent_consult_id=?2 AND partition_id=?3",
                params![child, k, part],
            )?;
            let gather = done(child, "verdict", "gather", -1, "", base + 10, "anthropic/claude-opus-5-5");
            let seat0 = Attempt {
                variant: Some("xhigh"),
                ..done(child, "verdict", "fanout", 0, "slot0:openai/gpt-6-astra", base + 200, "openai/gpt-6-astra")
            };
            let seat1 = done(child, "verdict", "fanout", 0, "slot1:anthropic/claude-opus-5-5", base + 210, "anthropic/claude-opus-5-5");
            let synthesis = done(child, "verdict", "synthesize", -1, "aggregator", base + 400, "openai/gpt-6-luna");
            for a in [&gather, &seat0, &seat1, &synthesis] {
                attempt(c, a)?;
            }
            registered.push(attempt_session(&seat0));
            c.execute(
                "UPDATE consult SET phase='done',terminal_reason='completed',updated_at=?2 WHERE consult_id=?1",
                params![child, base + 500],
            )?;
        }
        attempt(c, &done(k, "verdict", "synthesize", -1, "aggregator", at + 3_000, "openai/gpt-6-luna"))?;
        c.execute(
            "UPDATE consult SET phase='done',terminal_reason='completed',updated_at=?2 WHERE consult_id=?1",
            params![k, at + 3_100],
        )?;
        Ok(())
    })?;
    for session in registered {
        store.record_entorhinal_ephemeral_session(
            &format!("alfonso:{session}"),
            EphemeralSessionKind::Consult,
            "fixture",
            at,
        )?;
    }
    Ok(())
}

/// Two verdict rounds with a model-backed evidence reader between them. The
/// increment rendered into round 2's prompts is not another model attempt.
pub fn seed_multi_round_consult(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 40_000;
    let k = MULTI_CONSULT;
    let reader = done(
        k,
        "verdict",
        "merge",
        0,
        "interpret:cache-race",
        at + 1_300,
        "openai/gpt-6-luna",
    );
    store.with_board_write_for_test(|c| {
        consult(c, k, "verdict", "done", 1, "Audit cache invalidation across two evidence rounds", at)?;
        for a in [
            done(k, "verdict", "classify", -1, "", at + 10, "openai/gpt-6-luna"),
            done(k, "verdict", "gather", -1, "", at + 200, "anthropic/claude-opus-5-5"),
            reader,
            done(k, "verdict", "synthesize", -1, "", at + 3_000, "openai/gpt-6-luna"),
        ] {
            attempt(c, &a)?;
        }
        for round in 0..2 {
            c.execute(
                "INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
                 VALUES(?1,?2,'[]','[]','fixture',?3,?4)",
                params![k, round, 30 + round * 5, at + 900 + round * 1_000],
            )?;
            for (slot, model) in [(0, "openai/gpt-6-astra"), (1, "anthropic/claude-opus-5-5")] {
                let subject = format!("slot{slot}:{model}");
                attempt(c, &done(k, "verdict", "fanout", round, &subject, at + 1_000 + round * 1_000 + slot * 10, model))?;
            }
        }
        Ok(())
    })?;
    register(store, &reader)?;
    Ok(())
}

/// A refired spec's ruling is applied before its first panel. Its aggregator
/// feeds a targeted regather before the second panel, then a final aggregator.
pub fn seed_multi_round_campaign(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 50_000;
    let k = MULTI_CAMPAIGN;
    let ruling = done(
        k,
        "spec",
        "fanout",
        0,
        crate::SPEC_RULING_APPLICATION_SUBJECT,
        at + 300,
        "openai/gpt-6-luna",
    );
    let aggregate = done(
        k,
        "spec",
        "merge",
        0,
        "spec-aggregator",
        at + 1_300,
        "openai/gpt-6-luna",
    );
    let regather = done(
        k,
        "spec",
        "fanout",
        1,
        crate::SPEC_EVIDENCE_REGATHER_SUBJECT,
        at + 1_600,
        "anthropic/claude-opus-5-5",
    );
    store.with_board_write_for_test(|c| {
        consult(c, k, "spec", "synthesize", 1, "Review the routing loader over two spec rounds", at)?;
        for a in [
            done(k, "spec", "gather", -1, "", at + 100, "anthropic/claude-opus-5-5"),
            ruling,
            aggregate,
            regather,
            done(k, "spec", "merge", 1, "spec-aggregator", at + 2_300, "openai/gpt-6-luna"),
        ] {
            attempt(c, &a)?;
        }
        for round in 0..2 {
            c.execute(
                "INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
                 VALUES(?1,?2,'[]','[]','fixture',?3,?4)",
                params![k, round, round * 5, at + 250 + round * 1_250],
            )?;
            for (slot, model) in [(0, "openai/gpt-6-astra"), (1, "anthropic/claude-opus-5-5")] {
                let subject = format!("slot{slot}:{model}");
                attempt(c, &done(k, "spec", "fanout", round, &subject, at + 1_000 + round * 1_000 + slot * 10, model))?;
            }
        }
        Ok(())
    })?;
    for a in [&ruling, &aggregate, &regather] {
        register(store, a)?;
    }
    Ok(())
}

/// Two rounds, a failed seat and a retried slice. The convergence ask is filed
/// after the next panel was pre-seated, but explicitly decides round zero.
pub fn seed_grouped_campaign(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 90_000;
    let k = GROUPED_CAMPAIGN;
    store.with_board_write_for_test(|c| {
        consult(c,k,"spec","dispatch",1,"Render delegated work as a tree",at)?;
        attempt(c,&done(k,"spec","gather",-1,"",at+100,"fixture/reader"))?;
        for round in 0..2 {
            c.execute("INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
              VALUES(?1,?2,'[]','[]','fixture',0,?3)",params![k,round,at+900+round*600])?;
            let seat = done(k,"spec","fanout",round,"slot0:fixture/reviewer",at+1000+round*1000,"fixture/reviewer");
            if round == 0 {
                attempt(c,&Attempt { state:"failed", error:Some("provider_timeout"), ..seat })?;
                attempt(c,&Attempt { n:2, created:at+1100, sent:Some(at+1105), settled:Some(at+1190), ..seat })?;
            } else { attempt(c,&seat)?; }
            attempt(c,&done(k,"spec","merge",round,"spec-aggregator",at+1300+round*1000,"fixture/aggregator"))?;
        }
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,scope,context,spec_round,asked_at,answered_at,answer)
          VALUES('opaque-convergence-question','parent_session',?1,'head-wg','Continue the review?','spec convergence decision','Decide the first review round.',0,?2,?3,'Continue')",
          params![k,at+1800,at+1900])?;
        c.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
          VALUES('grouped-slice','task','Draw the delegation tree','in_progress',?1,?1,?2,0,'s1')",params![at+3000,k])?;
        task(c,"grouped-first","error",at+3100,Some(at+3200))?;
        task(c,"grouped-retry","running",at+3300,None)?;
        for (id,bg,created) in [("grouped-execution-first","grouped-first",at+3100),("grouped-execution-retry","grouped-retry",at+3300)] {
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
              VALUES(?1,'grouped-slice',?2,?3,'/fixture')",params![id,bg,created])?;
        }
        c.execute("UPDATE work_item_executions SET terminal_state='superseded_by_relaunch',terminalized_at=?1 WHERE id='grouped-execution-first'",[at+3300])?;
        Ok(())
    })
}

/// Sorting a round's first seat before its same-clock summary can put the
/// summary just past the response bound. The group reference remains useful
/// even though a client must display the kept seat ungrouped for this reply.
pub fn seed_truncated_group_campaign(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let k = TRUNCATED_GROUP_CAMPAIGN;
    store.with_board_write_for_test(|c| {
        consult(
            c,
            k,
            "spec",
            "fanout",
            0,
            "A retained round beyond the response bound",
            T,
        )?;
        let gather = done(k, "spec", "gather", -1, "", T + 100, "fixture/reader");
        for n in 1..=999 {
            let at = T + n * 100;
            attempt(
                c,
                &Attempt {
                    replacement: n - 1,
                    state: if n == 999 { "replied" } else { "superseded" },
                    created: at,
                    sent: Some(at + 5),
                    settled: Some(at + 90),
                    ..gather
                },
            )?;
        }
        attempt(
            c,
            &done(
                k,
                "spec",
                "fanout",
                0,
                "slot0:fixture/reviewer",
                T + 100_000,
                "fixture/reviewer",
            ),
        )?;
        Ok(())
    })
}

/// A finished consult whose gather failed twice and succeeded on its third
/// attempt. Only that third gather's evidence reached the panel; the two
/// replaced gathers are dead ends under classify.
pub fn seed_retried_gather_consult(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 60_000;
    let k = RETRIED_GATHER_CONSULT;
    let first = done(
        k,
        "verdict",
        "gather",
        -1,
        "",
        at + 200,
        "anthropic/claude-opus-5-5",
    );
    let gathers = [
        Attempt {
            state: "superseded",
            error: Some("provider_timeout"),
            ..first
        },
        Attempt {
            n: 2,
            state: "superseded",
            error: Some("provider_timeout"),
            created: at + 400,
            sent: Some(at + 405),
            settled: Some(at + 490),
            ..first
        },
        Attempt {
            n: 3,
            created: at + 600,
            sent: Some(at + 605),
            settled: Some(at + 690),
            ..first
        },
    ];
    let seat0 = done(
        k,
        "verdict",
        "fanout",
        0,
        "slot0:openai/gpt-6-astra",
        at + 1_000,
        "openai/gpt-6-astra",
    );
    store.with_board_write_for_test(|c| {
        consult(
            c,
            k,
            "verdict",
            "done",
            0,
            "Design review of the rich UI design note",
            at,
        )?;
        attempt(
            c,
            &done(
                k,
                "verdict",
                "classify",
                -1,
                "",
                at + 10,
                "openai/gpt-6-luna",
            ),
        )?;
        for a in &gathers {
            attempt(c, a)?;
        }
        attempt(c, &seat0)?;
        attempt(
            c,
            &done(
                k,
                "verdict",
                "fanout",
                0,
                "slot1:anthropic/claude-opus-5-5",
                at + 1_010,
                "anthropic/claude-opus-5-5",
            ),
        )?;
        attempt(
            c,
            &done(
                k,
                "verdict",
                "synthesize",
                -1,
                "aggregator",
                at + 2_000,
                "openai/gpt-6-luna",
            ),
        )?;
        Ok(())
    })?;
    for a in [&gathers[2], &seat0] {
        register(store, a)?;
    }
    Ok(())
}

/// A campaign whose gather was replaced for each listed reason code,
/// including a stored cause and an unknown future code, before succeeding.
pub fn seed_replaced_steps_campaign(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 80_000;
    let k = REPLACED_STEPS_CAMPAIGN;
    let reasons = [
        ("cancel_grace_interrupted_run_superseded", None),
        ("cancel_grace_terminal_without_result_superseded", None),
        ("cancel_grace_missing_run_superseded", None),
        ("cancel_grace_active_run_superseded", None),
        ("cancel_grace_unqueryable_run_superseded", None),
        (
            "cancel_grace_active_run_superseded",
            Some("cancelled_at_deadline_while_generating"),
        ),
        ("cancel_grace_future_reason_superseded", None),
    ];
    store.with_board_write_for_test(|c| {
        consult(
            c,
            k,
            "spec",
            "done",
            0,
            "Recover replaced campaign steps",
            at,
        )?;
        for (i, (code, cause)) in reasons.iter().enumerate() {
            attempt(
                c,
                &Attempt {
                    replacement: i as i64,
                    state: "superseded",
                    error: Some(code),
                    cause: *cause,
                    ..done(
                        k,
                        "spec",
                        "gather",
                        -1,
                        "",
                        at + 100 + i as i64 * 200,
                        "openai/gpt-6-astra",
                    )
                },
            )?;
        }
        attempt(
            c,
            &Attempt {
                replacement: reasons.len() as i64,
                ..done(
                    k,
                    "spec",
                    "gather",
                    -1,
                    "",
                    at + 1_500,
                    "openai/gpt-6-astra",
                )
            },
        )?;
        Ok(())
    })
}

/// A V1 spec campaign capped at one round, now in dispatch. After round 1's
/// aggregator, the store pre-seated a round 2 panel that the cap rules out;
/// the convergence decision, the slice plan and the slice dispatch decision
/// followed that aggregator.
pub fn seed_capped_campaign(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 70_000;
    let k = CAPPED_CAMPAIGN;
    let aggregate = done(
        k,
        "spec",
        "merge",
        0,
        "spec-aggregator",
        at + 1_200,
        "openai/gpt-6-luna",
    );
    store.with_board_write_for_test(|c| {
        consult(c, k, "spec", "dispatch", 0, "Plan phase 1 of the renderer in one capped round", at)?;
        c.execute(
            "INSERT INTO campaign
             (campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
              spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
              objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
              authority_revision,authority_plan_hash,authority_decision,round_cursor,epoch_counter,
              created_at,updated_at)
             VALUES (?1,'dispatch',0,'/fixture/draft.md',1,1,'{}','[]','{}','{}','{}','{}','{}','','',
              1,'hash','operator_raw',1,0,?2,?2)",
            params![k, at],
        )?;
        attempt(c, &done(k, "spec", "gather", -1, "", at + 100, "anthropic/claude-opus-5-5"))?;
        // Round 1 ran; round 2's panel was pre-seated after the aggregator
        // but never sent.
        for (round, created) in [(0, at + 900), (1, at + 1_300)] {
            c.execute(
                "INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
                   evidence_watermark,created_at) VALUES(?1,?2,'[]','[]','fixture',0,?3)",
                params![k, round, created],
            )?;
        }
        for (slot, model) in [(0, "openai/gpt-6-astra"), (1, "anthropic/claude-opus-5-5")] {
            let subject = format!("slot{slot}:{model}");
            attempt(c, &done(k, "spec", "fanout", 0, &subject, at + 1_000 + slot * 10, model))?;
        }
        attempt(c, &aggregate)?;
        let ask = "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
            question,scope,blocking,asked_at,answered_at,answer) VALUES(?1,'parent_session',?2,NULL,'head-wg',
            'Proceed?',?3,1,?4,?5,'yes')";
        c.execute(ask, params!["ask_wg_capped_convergence", k, "spec convergence decision", at + 1_400, at + 1_500])?;
        attempt(c, &done(k, "spec", "synthesize", -1, "spec-aggregator-slice-plan", at + 1_600, "openai/gpt-6-luna"))?;
        c.execute(ask, params!["ask_wg_capped_dispatch", k, "campaign slice dispatch", at + 1_800, at + 1_850])?;
        Ok(())
    })?;
    register(store, &aggregate)?;
    Ok(())
}

fn task(
    c: &Connection,
    id: &str,
    state: &str,
    started: i64,
    completed: Option<i64>,
) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,
           status_snapshot,time_created,time_updated,started_at,completed_at,model_json)
         VALUES(?1,'head-wg',?2,?1,'broca',?3,?3,?4,?4,?4,?5,
           '{\"providerID\":\"anthropic\",\"modelID\":\"claude-opus-5-5\",\"variant\":\"high\"}')",
        params![id, format!("session-{id}"), state, started, completed],
    )?;
    Ok(())
}

/// An unsettled slice with a failed first execution and a delivered second
/// execution. The second execution delivered, was sent back once, and delivered again.
pub fn seed_revived_delivery(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        consult(c, REVIVED_CAMPAIGN, "spec", "dispatch", 0, "Review the revised loader", T)?;
        c.execute(
            "INSERT INTO work_graph_mint(campaign_id,revision,epic_id,payload_hash,payload_json,rigor,verifier_inventory,created_at)
             VALUES(?1,0,'wi:ct_wg_revived:0:e',?2,'{}','R1',1,?3)",
            params![REVIVED_CAMPAIGN, DIGEST, T + 500],
        )?;
        c.execute(
            "INSERT INTO work_items(id,type,title,status,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
             VALUES('wi:ct_wg_revived:0:s2','task','Point the module at the shared loader','in_progress',?1,?1,?2,0,'s2')",
            params![T + 750, REVIVED_CAMPAIGN],
        )?;
        task(c, "bg_wg_revived_prior", "error", T + 1_000, Some(T + 5_000))?;
        task(c, "bg_wg_revived", "completed", T + 60_000, Some(T + 38_880_000))?;
        // A follow-up resets the current leg's clock, not the execution's first start.
        c.execute(
            "UPDATE manager_task SET started_at=?1,completed_at=?2,time_updated=?2 WHERE background_task_id='bg_wg_revived'",
            params![T + 38_940_000, T + 65_940_000],
        )?;
        for (id, bg, created, terminal, ended) in [
            ("x_wg_revived_prior", "bg_wg_revived_prior", T + 900, Some("superseded_by_relaunch"), Some(T + 59_000)),
            ("x_wg_revived", "bg_wg_revived", T + 59_000, None, None),
        ] {
            c.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory,terminal_state,terminalized_at)
                 VALUES(?1,'wi:ct_wg_revived:0:s2',?2,?3,'/fixture',?4,?5)",
                params![id, bg, created, terminal, ended],
            )?;
        }
        Ok(())
    })?;
    store.record_agent_work_session("alfonso:session-bg_wg_revived", T + 60_000)?;
    Ok(())
}

/// A V1 spec campaign in dispatch: gather, an answered clarifying question,
/// one panel round with two seats and the aggregator, a convergence decision,
/// the slice plan and mint, two slices and a verifier. Slice 2's first mason
/// errored and was relaunched; the relaunch is still running.
pub fn seed_campaign(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let at = T + 20_000;
    let k = CAMPAIGN;
    let seat0 = done(
        k,
        "spec",
        "fanout",
        0,
        "slot0:openai/gpt-6-astra",
        at + 1_000,
        "openai/gpt-6-astra",
    );
    store.with_board_write_for_test(|c| {
        consult(c, k, "spec", "dispatch", 0, "Split the routing config loader into a reusable crate", at)?;
        attempt(c, &done(k, "spec", "gather", -1, "", at + 100, "anthropic/claude-opus-5-5"))?;
        let ask = "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
            question,scope,blocking,asked_at,answered_at,answer) VALUES(?1,'parent_session',?2,?3,'head-wg',
            'Which crate owns the loader?',?4,1,?5,?6,'routing-core')";
        c.execute(ask, params!["ask_wg_clarify", k, k, "spec clarification", at + 300, at + 400])?;
        c.execute(
            "INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
               evidence_watermark,created_at) VALUES(?1,0,'[]','[]','fixture',0,?2)",
            params![k, at + 900],
        )?;
        attempt(c, &seat0)?;
        attempt(c, &done(k, "spec", "fanout", 0, "slot1:anthropic/claude-opus-5-5", at + 1_010, "anthropic/claude-opus-5-5"))?;
        attempt(c, &done(k, "spec", "merge", 0, "spec-aggregator", at + 1_200, "openai/gpt-6-luna"))?;
        c.execute(ask, params!["ask_wg_decision", k, None::<String>, "spec convergence decision", at + 1_400, at + 1_500])?;
        attempt(c, &done(k, "spec", "synthesize", -1, "spec-aggregator-slice-plan", at + 1_600, "openai/gpt-6-luna"))?;
        c.execute(
            "INSERT INTO work_graph_mint(campaign_id,revision,epic_id,payload_hash,payload_json,rigor,verifier_inventory,created_at)
             VALUES(?1,0,'wi:ct_wg_campaign:0:e',?2,'{}','R1',1,?3)",
            params![k, DIGEST, at + 1_800],
        )?;
        for (role, kind, title, status, completed, delivery) in [
            ("e", "epic", "Routing config loader", "open", None, None),
            ("s1", "task", "Move the loader into routing-core", "done", Some(at + 4_000), Some("bg_wg_s1")),
            ("s1v", "task", "Verify the loader move", "open", None, None),
            ("s2", "task", "Point the module at the shared loader", "in_progress", None, None),
        ] {
            c.execute(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at,completed_at,campaign_id,
                   campaign_revision,campaign_role,requires_merged_ref,delivery_execution_id)
                 VALUES(?1,?2,?3,?4,?5,?5,?6,?7,0,?8,?9,?10)",
                params![
                    format!("wi:{k}:0:{role}"),
                    kind,
                    title,
                    status,
                    at + 1_900,
                    completed,
                    k,
                    role,
                    i64::from(role.ends_with('v')),
                    delivery
                ],
            )?;
        }
        for (n, (from, to, kind)) in [("s1", "s2", "blocks"), ("s1", "s1v", "blocks"), ("s1v", "s1", "validates")]
            .into_iter()
            .enumerate()
        {
            c.execute(
                "INSERT INTO work_item_deps(id,from_id,to_id,type,created_at) VALUES(?1,?2,?3,?4,?5)",
                params![format!("dep_wg_{n}"), format!("wi:{k}:0:{from}"), format!("wi:{k}:0:{to}"), kind, at + 1_900],
            )?;
        }
        task(c, "bg_wg_s1", "completed", at + 2_000, Some(at + 3_900))?;
        task(c, "bg_wg_s2a", "error", at + 4_100, Some(at + 4_500))?;
        c.execute(
            "UPDATE manager_task SET terminal_reason='session_error',
               last_error='broca run run-sid-wg-s2a ended in error: class transient; provider code server_error; HTTP 500; the runner said: Internal error'
             WHERE background_task_id='bg_wg_s2a'",
            [],
        )?;
        task(c, "bg_wg_s2b", "running", at + 4_600, None)?;
        for (id, item, bg, created) in [
            ("x_wg_s1", "s1", "bg_wg_s1", at + 2_000),
            ("x_wg_s2a", "s2", "bg_wg_s2a", at + 4_100),
            ("x_wg_s2b", "s2", "bg_wg_s2b", at + 4_600),
        ] {
            c.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                 VALUES(?1,?2,?3,?4,'/fixture')",
                params![id, format!("wi:{k}:0:{item}"), bg, created],
            )?;
        }
        c.execute(
            "UPDATE work_item_executions SET terminal_state='superseded_by_relaunch',terminalized_at=?1 WHERE id='x_wg_s2a'",
            [at + 4_600],
        )?;
        c.execute(
            "INSERT INTO work_execution_relaunch(prior_background_task_id,relaunched_background_task_id,
               launch_idempotency_key,caller_session_id,created_at) VALUES('bg_wg_s2a','bg_wg_s2b','fixture','head-wg',?1)",
            [at + 4_600],
        )?;
        Ok(())
    })?;
    register(store, &seat0)?;
    store.record_agent_work_session("alfonso:session-bg_wg_s1", at + 2_000)?;
    store.record_agent_work_session("alfonso:session-bg_wg_s2b", at + 4_600)?;
    Ok(())
}

/// Settle one attempt as answered, for tests that watch the version move.
pub fn settle_attempt(
    store: &AlfonsoCoreStore,
    attempt_id: &str,
    at: i64,
) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute(
            "UPDATE llm_attempt SET state='replied',sent_at=COALESCE(sent_at,?2),settled_at=?2 WHERE attempt_id=?1",
            params![attempt_id, at],
        )?;
        Ok(())
    })
}

/// Remove an empty graph root so tests can check that its watch ends with work_not_found.
pub fn remove_empty_consult(store: &AlfonsoCoreStore, id: &str) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute("DELETE FROM consult WHERE consult_id=?1", [id])?;
        Ok(())
    })
}

/// A live consult with `seats` seat attempts in one round, for the node bound.
pub fn seed_wide_consult(
    store: &AlfonsoCoreStore,
    id: &str,
    seats: usize,
) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        consult(c, id, "verdict", "fanout", 0, "A very wide panel", T)?;
        for slot in 0..seats {
            let subject = format!("slot{slot}:fixture/model");
            attempt(
                c,
                &done(
                    id,
                    "verdict",
                    "fanout",
                    0,
                    &subject,
                    T + slot as i64,
                    "fixture/model",
                ),
            )?;
        }
        Ok(())
    })
}
