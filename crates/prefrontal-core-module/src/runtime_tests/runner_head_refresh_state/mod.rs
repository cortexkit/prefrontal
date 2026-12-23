//! Opt-in rehearsal on disposable copies of the live store and its archive.

mod parity;
mod schema_fixtures;

use std::{
    collections::BTreeMap,
    env,
    fs::File,
    io,
    path::PathBuf,
    time::{Duration, Instant},
};

use prefrontal_core_store::{
    dev_descriptor, runner_head_typed::conversion::rehearsal::frozen_bindings, AlfonsoCoreStore,
};
use serde_json::json;

fn path(var: &str) -> PathBuf {
    let path =
        PathBuf::from(env::var_os(var).unwrap_or_else(|| panic!("set {var} to a store.db path")));
    assert_eq!(
        path.file_name().and_then(|name| name.to_str()),
        Some("store.db")
    );
    assert!(
        path.with_file_name("archive.db").is_file(),
        "{var}: missing archive.db alongside store.db"
    );
    path.canonicalize().unwrap()
}

fn boot(path: &std::path::Path, temperature: &str) -> (AlfonsoCoreStore, Duration) {
    let descriptor = dev_descriptor(prefrontal_core::MODULE_ID, path.to_str().unwrap());
    let start = Instant::now();
    let store = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
    let time = start.elapsed();
    println!(
        "open_plus_migrate_{temperature}_ms={:.3}",
        time.as_secs_f64() * 1000.0
    );
    (store, time)
}

#[test]
#[ignore = "requires a frozen snapshot and disposable cold and warm clone pairs; never supply live paths"]
fn live_store_rehearsal() {
    let frozen = path("PREFRONTAL_REHEARSAL_FROZEN");
    let cold = path("PREFRONTAL_REHEARSAL_COLD");
    let warm = path("PREFRONTAL_REHEARSAL_WARM");
    assert!(
        frozen != cold && frozen != warm && cold != warm,
        "use independent clone pairs"
    );
    assert!(
        frozen.metadata().unwrap().permissions().readonly(),
        "the baseline must be read-only"
    );

    // The first open on the cold clone has no explicit prewarming. Fully read
    // the warm clone files before timing its first SQLite open (including schema setup).
    drop(boot(&cold, "cold").0);
    for file in [&warm, &warm.with_file_name("archive.db")] {
        io::copy(&mut File::open(file).unwrap(), &mut io::sink()).unwrap();
    }
    let (store, warm_time) = boot(&warm, "warm");
    let start = Instant::now();
    let pass = store
        .runner_head_converter()
        .run_pending()
        .unwrap()
        .unwrap();
    println!(
        "conversion_ms={:.3} converted={} blocked={} discarded={} finalized={}",
        start.elapsed().as_secs_f64() * 1000.0,
        pass.converted.len(),
        pass.blocked.len(),
        pass.discarded.len(),
        pass.finalized
    );

    let old = frozen_bindings(&frozen).unwrap();
    assert_eq!(old.len(), 57, "expected the Nov 24 rehearsal snapshot");
    let status =
        crate::runner_head_refresh::status(&store, json!({}), crate::clock::now_ms()).unwrap();
    let status_bytes = serde_json::to_vec(&status).unwrap().len();
    let entries = status["agents"].as_array().unwrap();
    println!(
        "status_list_payload_bytes={status_bytes} status_list_agents={}",
        entries.len()
    );

    let mut plans = BTreeMap::new();
    let mut occurrences = 0;
    let mut parity_failures = 0;
    let mut unknown_applied = 0;
    for source in &old {
        let agent = &source.agent;
        occurrences += parity::collect_plans(source, &mut plans);
        if let Some(reason) = &source.terminal {
            println!("discarded {agent}: {reason}");
            assert!(pass.discarded.contains(agent));
        } else if pass.blocked.contains(agent) {
            let reason = source
                .block_reason()
                .expect_err("why did this binding block?");
            println!("blocked {agent}: {reason}");
        } else {
            assert!(
                pass.converted.contains(agent),
                "unaccounted binding: {agent}"
            );
            let entry = entries.iter().find(|e| e["agent_id"] == *agent).unwrap();
            let comparison = parity::compare(&store, source, entry);
            if comparison.applied_unknown {
                println!("applied_plan_unknown {agent}");
                unknown_applied += 1;
            }
            if !comparison.mismatches.is_empty() {
                println!(
                    "parity mismatch {agent}: {}",
                    comparison.mismatches.join(", ")
                );
                parity_failures += 1;
            }
        }
    }
    let stored_keys = store.rehearsal_plan_keys().unwrap();
    for key in &stored_keys {
        let actual = store.expand_runner_head_plan(key).unwrap().unwrap();
        parity::assert_wire_bytes(key, &plans[key], &actual);
    }
    store
        .rehearsal_roundtrip_plans(&plans, parity::assert_wire_bytes)
        .unwrap();
    println!("plan_occurrences={occurrences} distinct_plan_bytes={} retained_plan_bodies={} parity_failures={parity_failures} applied_unknown={unknown_applied}", plans.len(), stored_keys.len());

    assert_eq!(
        pass.converted.len() + pass.blocked.len() + pass.discarded.len(),
        old.len()
    );
    assert!(
        pass.blocked.is_empty(),
        "the rehearsal must quarantine no live bindings"
    );
    assert!(
        pass.finalized,
        "a clean rehearsal must drop the retired storage"
    );
    assert_eq!(
        parity_failures, 0,
        "see the reported bindings and field names"
    );
    assert!(
        warm_time < Duration::from_secs(5),
        "warm boot exceeded the 5 s budget"
    );
}

#[test]
fn wire_variants_under_one_identity_roundtrip_independently() {
    let dir = prefrontal_core_store::ScratchDir::new("runner-head-wire-variants");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "runner-head-wire-variants",
        dir.path().join("store.db").to_str().unwrap(),
    ))
    .unwrap();
    let a = json!({"senders":[{"templates":[{"n":1}]}]});
    let b = json!({"senders":[{"templates":[{"n":1.0}]}]});
    let key_a = parity::sha(&a);
    let key_b = parity::sha(&b);
    assert_ne!(key_a, key_b);
    store
        .rehearsal_roundtrip_plans(
            &BTreeMap::from([(key_a, a), (key_b, b)]),
            parity::assert_wire_bytes,
        )
        .unwrap();
    assert!(
        store.rehearsal_plan_keys().unwrap().is_empty(),
        "wire rehearsal must roll back its writes"
    );
}
