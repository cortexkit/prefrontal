//! Opt-in measurements against an explicitly supplied, disposable store copy.

use super::*;
use prefrontal_core::write_ledger::with_store_label;

// Preserve the old receipt predicate for an in-process, same-build comparison.
// All other selection, ordering and write logic matches the old expiry pass.
fn legacy_expire(store: &AlfonsoCoreStore, now: i64) -> Vec<String> {
    let sql = EXPIRED_DELIVERIES_SQL.replace(
        "NOT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i ON i.item_id=m.item_id
           WHERE m.recipient_agent_id=delivery.agent_id AND m.message_id=delivery.delivery_id
             AND i.family='peer_message' AND i.state IN ('in_flight','unconfirmed','landed'))",
        "NOT EXISTS(SELECT 1 FROM inbox_item i,json_each(i.source_json,'$.message_ids') m
           WHERE i.family='peer_message' AND json_extract(i.source_json,'$.recipient_agent_id')=delivery.agent_id
             AND m.value=delivery.delivery_id AND i.state IN ('in_flight','unconfirmed','landed'))",
    );
    assert!(sql.contains("json_each"));
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let rows = tx
                .prepare(&format!(
                    "{sql} ORDER BY delivery.expires_at_ms,delivery.agent_id,delivery.delivery_id"
                ))?
                .query_map(params![now], |r| {
                    Ok((row_to_delivery(r)?, r.get::<_, String>(15)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut bounces = Vec::new();
            for (delivery, name) in rows {
                if let Some(id) =
                    bounce_agent_delivery(&tx, &delivery, &name, "delivery_ttl_expired", now)?
                {
                    bounces.push(id);
                }
            }
            tx.commit()?;
            Ok(bounces)
        })
        .unwrap()
}

#[test]
#[ignore = "requires REGISTRY_EXPIRY_COPY pointing to an owned offline database copy"]
fn agent_registry_expiry_copy_writer_timings() {
    let path = std::env::var("REGISTRY_EXPIRY_COPY").expect("owned offline database copy");
    assert!(path.ends_with("target/scratch/store-core.db"));
    let store = crate::open_production_copy(
        &path,
        AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
    )
    .unwrap();
    store
        .with_conn(crate::bus_peer::register_functions)
        .unwrap();
    store.set_store_timing_enabled_for_test(true);
    let templates = store
        .with_read(|c| {
            c.prepare(
                "SELECT agent_id,delivery_id,expires_at_ms FROM agent_delivery
            WHERE failure_reason='delivery_ttl_expired' ORDER BY bounced_at_ms DESC LIMIT 2",
            )?
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(templates.len(), 2);
    let now = templates.iter().map(|r| r.2).max().unwrap() + 1;
    let heads = store.with_read(|c| {
        c.prepare("SELECT agent_id FROM agent WHERE role='head' AND terminal_reason IS NULL ORDER BY agent_id LIMIT 26")?
            .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    assert_eq!(heads.len(), 26);
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    for (mode, count) in [
        ("before-one", 1),
        ("after-one", 1),
        ("before-26", 26),
        ("after-26", 26),
    ] {
        let started = std::time::Instant::now();
        for (index, head) in heads.iter().take(count).enumerate() {
            let key = crate::inbox::DndLayerKey::MoveHold(head.clone());
            store
                .inbox_dnd_set(&key, now + 300_000, now)
                .unwrap()
                .unwrap();
            let ids: Vec<_> = (0..2)
                .map(|n| format!("pm_expiry_timing_{run_id}_{mode}_{index}_{n}"))
                .collect();
            store.with_conn(|c| {
                let tx = c.unchecked_transaction()?;
                for (n, (agent, original, _)) in templates.iter().enumerate() {
                    tx.execute("INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,
                            urgency,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts)
                        SELECT ?3,?4,canonical_request_hash,canonical_body_bytes,urgency,'accepted_queued','queued',
                            ?5,sender_agent_id,queued_at_ms,?6,0 FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                        params![agent, original, head, ids[n], next_delivery_order(&tx, head)?, now - 1])?;
                    tx.execute("INSERT INTO peer_messages(id,from_name,to_name,body,urgency,created_at,recipient_agent_id)
                        VALUES(?1,'offline-timing','offline-timing','offline timing','normal',?2,?3)",
                        params![ids[n], now - 1, head])?;
                }
                tx.commit()
            }).unwrap();
            let bounces = if mode.starts_with("before") {
                with_store_label(format!("expiry-timing:{mode}:writer"), || {
                    legacy_expire(&store, now)
                })
            } else {
                let prepared = with_store_label(format!("expiry-timing:{mode}:reader"), || {
                    store.prepare_delivery_expiries(now).unwrap()
                });
                with_store_label(format!("expiry-timing:{mode}:writer"), || {
                    store
                        .commit_delivery_expiries(&prepared, now)
                        .unwrap()
                        .expect("offline copy cannot change during preparation")
                })
            };
            assert_eq!(bounces.len(), 2, "mode={mode} index={index}");
            store
                .with_conn(|c| {
                    let tx = c.unchecked_transaction()?;
                    for id in ids.iter().chain(bounces.iter()) {
                        tx.execute(
                            "DELETE FROM agent_delivery WHERE delivery_id=?1",
                            params![id],
                        )?;
                        tx.execute("DELETE FROM peer_messages WHERE id=?1", params![id])?;
                    }
                    tx.commit()
                })
                .unwrap();
            store.inbox_dnd_clear(&key, now + 1).unwrap();
        }
        println!(
            "mode={mode} holds={count} expired_deliveries={} wall_with_setup_ms={:.3}",
            count * 2,
            started.elapsed().as_secs_f64() * 1000.
        );
    }
    for (label, count, total, max) in store
        .access_timing
        .totals_for_probe()
        .into_iter()
        .filter(|r| r.0.starts_with("expiry-timing:"))
    {
        println!(
            "hold label={label} count={count} total_ms={:.3} max_ms={:.3}",
            total.as_secs_f64() * 1000.,
            max.as_secs_f64() * 1000.
        );
    }
}
