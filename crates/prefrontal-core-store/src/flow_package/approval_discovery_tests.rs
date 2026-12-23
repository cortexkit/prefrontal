use std::ffi::{c_void, CStr};
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use rusqlite::{ffi, Connection};

use super::*;
use crate::flow_install::code_hash;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

static DISCOVERY_QUERIES: AtomicUsize = AtomicUsize::new(0);

unsafe extern "C" fn count_discovery(
    _: u32,
    _: *mut c_void,
    statement: *mut c_void,
    _: *mut c_void,
) -> i32 {
    let sql = unsafe { ffi::sqlite3_sql(statement.cast()) };
    if !sql.is_null()
        && unsafe { CStr::from_ptr(sql) }
            .to_bytes()
            .starts_with(b"WITH identities(package,version)")
    {
        DISCOVERY_QUERIES.fetch_add(1, Ordering::SeqCst);
    }
    0
}

#[test]
fn referenced_approval_discovery_is_one_reader_query() {
    let scratch = ScratchDir::new("flow-approval-discovery");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "flow-approval-discovery",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    for (version, state) in [
        (1, PackageApprovalState::Revoked),
        (2, PackageApprovalState::Approved),
        (3, PackageApprovalState::Pending),
        (4, PackageApprovalState::Declined),
        (5, PackageApprovalState::Approved),
    ] {
        let manifest = serde_json::json!({"id":"p","version":version,"ops":[]}).to_string();
        store
            .register_flow_package("p", version, &code_hash("", &manifest), &manifest, 1)
            .unwrap();
        store
            .set_flow_package_approval("p", version, state, 2)
            .unwrap();
    }
    for n in 0..24 {
        let head = format!("agent_fleet_{n:02}");
        store
            .register_inbox_test_head(&head, "opencode", &format!("flow-session-{n}"))
            .unwrap();
        let id = store
            .upsert_flow_instance("p", &head, Some(3), None, 1)
            .unwrap()
            .flow_id;
        store.with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE flow_instance SET confirmed_version=2,pin_version=4,removed_at_ms=1 WHERE flow_id=?1",
                [&id],
            )?;
            conn.execute("INSERT INTO flow_instance_admitted_version(flow_id,package,version) VALUES(?1,'p',1)", [&id])?;
            Ok(())
        }).unwrap();
    }
    store
        .register_inbox_test_head("agent_other", "opencode", "flow-session-other")
        .unwrap();
    let id = store
        .upsert_flow_instance("p", "agent_other", Some(99), None, 1)
        .unwrap()
        .flow_id;
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE flow_instance SET pin_version=5 WHERE flow_id=?1",
                [&id],
            )?;
            Ok(())
        })
        .unwrap();

    store
        .with_read(|conn: &Connection| {
            assert_eq!(
                unsafe {
                    ffi::sqlite3_trace_v2(
                        conn.handle(),
                        ffi::SQLITE_TRACE_STMT as u32,
                        Some(count_discovery),
                        ptr::null_mut(),
                    )
                },
                ffi::SQLITE_OK
            );
            Ok(())
        })
        .unwrap();
    DISCOVERY_QUERIES.store(0, Ordering::SeqCst);
    let held = store.hold_writer_for_test("approval-discovery");
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        let store = &store;
        scope.spawn(move || tx.send(store.flow_referenced_approval_states()).unwrap());
        let result = rx.recv_timeout(Duration::from_secs(2));
        drop(held);
        let states = result.expect("discovery waited for the writer").unwrap();
        assert_eq!(
            states,
            [
                (("p".to_owned(), 1), "revoked".to_owned()),
                (("p".to_owned(), 2), "approved".to_owned()),
                (("p".to_owned(), 3), "pending".to_owned()),
                (("p".to_owned(), 4), "declined".to_owned()),
                (("p".to_owned(), 5), "approved".to_owned()),
            ]
            .into_iter()
            .collect()
        );
    });
    assert_eq!(DISCOVERY_QUERIES.load(Ordering::SeqCst), 1);
}
