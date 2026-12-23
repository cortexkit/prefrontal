use std::cell::Cell;
use std::ffi::{c_void, CStr};
use std::ptr;

use rusqlite::ffi;
use serde_json::json;

use super::*;
use crate::flow_install::code_hash;
use crate::flow_package::PackageApprovalState;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const HEADS: usize = 40;
const FLOWS_PER_HEAD: usize = 6;

thread_local! {
    static INSTANCE_SELECTS: Cell<usize> = const { Cell::new(0) };
}

unsafe extern "C" fn count_instance_select(
    _: u32,
    _: *mut c_void,
    statement: *mut c_void,
    _: *mut c_void,
) -> i32 {
    let sql = unsafe { ffi::sqlite3_sql(statement.cast()) };
    if !sql.is_null() {
        let sql = unsafe { CStr::from_ptr(sql) }.to_bytes();
        let table = b"FROM flow_instance";
        if sql.starts_with(b"SELECT") && sql.windows(table.len()).any(|s| s == table) {
            INSTANCE_SELECTS.with(|count| count.set(count.get() + 1));
        }
    }
    0
}

#[test]
fn flow_instance_fleet_sweep_lists_in_one_indexed_select_each() {
    let scratch = ScratchDir::new("flow-instance-fleet");
    let store = open_migrated_for_tests(&dev_descriptor(
        "flow-instance-fleet",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    // The test counts indexed SELECTs, not the durability of its fixture. Seed
    // all 240 instances through the real writes without syncing each commit.
    let synchronous = store
        .with_conn(|conn| {
            let previous: i64 = conn.pragma_query_value(None, "synchronous", |row| row.get(0))?;
            conn.pragma_update(None, "synchronous", "OFF")?;
            Ok(previous)
        })
        .unwrap();
    let heads: Vec<_> = (0..HEADS).map(|n| format!("agent_fleet_{n:02}")).collect();
    let packages: Vec<_> = (0..FLOWS_PER_HEAD)
        .map(|n| format!("fleet-flow-{n}"))
        .collect();
    for (package, version) in packages
        .iter()
        .map(|package| (package, 1))
        .chain([(&packages[0], 2)])
    {
        let manifest = json!({"id":package,"version":version,"ops":[]}).to_string();
        store
            .register_flow_package(package, version, &code_hash("", &manifest), &manifest, 1)
            .unwrap();
        store
            .set_flow_package_approval(package, version, PackageApprovalState::Approved, 2)
            .unwrap();
    }
    for (n, head) in heads.iter().enumerate() {
        store
            .register_inbox_test_head(head, "opencode", &format!("flow-session-{n}"))
            .unwrap();
        for package in &packages {
            let id = store
                .upsert_flow_instance(package, head, Some(1), None, 3)
                .unwrap()
                .flow_id;
            let marker = store
                .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 1 }, 4)
                .unwrap();
            store
                .record_flow_instance_reply(&id, marker.generation, InstanceReply::Applied, 5)
                .unwrap();
        }
    }
    store
        .with_conn(|conn| conn.pragma_update(None, "synchronous", synchronous))
        .unwrap();
    let ensure = instance_flow_id(&packages[0], &heads[0]);
    let remove = instance_flow_id(&packages[1], &heads[0]);
    store
        .commit_flow_instance_marker(&ensure, InstanceOp::Ensure { version: 2 }, 6)
        .unwrap();
    store
        .commit_flow_instance_marker(&remove, InstanceOp::Remove, 6)
        .unwrap();
    let expected_ensure = store.flow_instance(&ensure).unwrap().unwrap();
    let expected_remove = store.flow_instance(&remove).unwrap().unwrap();
    assert_eq!(expected_ensure.admitted_versions, [1, 2]);
    assert_eq!(expected_remove.removed_at_ms, Some(6));
    assert!(expected_remove.admitted_versions.is_empty());

    for (agent, index) in [
        (None, "sqlite_autoindex_flow_instance_2"),
        (Some(heads[0].as_str()), "flow_instance_agent"),
    ] {
        store
            .with_read(|conn| {
                let mut statement = conn.prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    list_instances_sql(agent.is_some())
                ))?;
                let details = statement
                    .query_map(rusqlite::params_from_iter(agent), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    details.iter().any(|line| line.contains(index)),
                    "{details:?}"
                );
                assert!(
                    details.iter().any(|line| line.contains("SEARCH v")
                        && line.contains("sqlite_autoindex_flow_instance_admitted_version_1")),
                    "{details:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    // Trace both handles so the count also covers reads routed through the writer.
    let install = |conn: &Connection| {
        assert_eq!(
            unsafe {
                ffi::sqlite3_trace_v2(
                    conn.handle(),
                    ffi::SQLITE_TRACE_STMT as u32,
                    Some(count_instance_select),
                    ptr::null_mut(),
                )
            },
            ffi::SQLITE_OK
        );
        Ok(())
    };
    store.with_read(install).unwrap();
    store.with_conn(install).unwrap();
    INSTANCE_SELECTS.set(0);

    // Model the list calls of a full reconcile: discover agents, read each
    // agent's targets and refresh health, then refresh health after the sweep.
    let all = store.flow_instances(None).unwrap();
    assert_eq!(all.len(), HEADS * FLOWS_PER_HEAD);
    assert_eq!(all[0], expected_ensure);
    assert_eq!(all[HEADS], expected_remove);
    for head in &heads {
        let scoped = store.flow_instances(Some(head)).unwrap();
        assert_eq!(scoped.len(), FLOWS_PER_HEAD);
        assert!(scoped
            .iter()
            .eq(all.iter().filter(|row| row.agent_id == *head)));
        assert_eq!(store.flow_instances(None).unwrap(), all);
    }
    assert_eq!(store.flow_instances(None).unwrap(), all);
    assert_eq!(INSTANCE_SELECTS.get(), 2 + HEADS * 2);
}
