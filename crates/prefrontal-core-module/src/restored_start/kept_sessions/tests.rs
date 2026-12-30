use std::{fs, path::Path};

use prefrontal_core_store::{open_migrated_for_tests, restored::Restored};
use rusqlite::{params, Connection};
use subc_client_rs::{test_support::ModuleHarness, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

use super::*;
use crate::{
    bind_identity_tests::initialized_handler_with_store, desktop_operator_vectors::exchange,
};

pub(in crate::restored_start) async fn bind(
    module: &mut ModuleHarness,
    channel: u16,
    principal: Principal,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("occipital", "test-chat-views"),
            )
            .with_principal(principal),
        )
        .await
}

pub(in crate::restored_start) fn seed(
    path: &Path,
    sessions: &[(&str, &str, Option<&str>, i64, i64)],
) {
    let mut conn = Connection::open(path).unwrap();
    let tx = conn.transaction().unwrap();
    for (id, session, title, created, delete_step) in sessions {
        tx.execute(
            "INSERT INTO quick_session_names VALUES(?1,?2)",
            params![session, id],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO quick_sessions(id,session,folder,persona,persona_version,persona_incarnation,
                persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,
                created_at_ms,open_request_key,opened,title,delete_step)
             VALUES(?1,?2,'/work','persona','1','I','{}','{}','provider','model',
                'broca','broca',?2,?4,?2,1,?3,?5)",
            params![id, session, title, created, delete_step],
        ).unwrap();
    }
    tx.commit().unwrap();
}

fn pass(store: &AlfonsoCoreStore, run: &str, this_computer: bool, here: Option<&Path>) {
    store
        .put_to_rest(
            &Restored {
                run,
                document_sha256: None,
                old_name: "Study",
                old_machine_id: "old-computer",
                copied_at_ms: 10,
                now: 100,
                this_computer,
                here,
                gone_fonsos: &[],
            },
            &mut |_| {},
        )
        .unwrap();
}

#[tokio::test]
async fn session_kept_on_restore_records_real_management_replies() {
    const FIRST: &str = "fixture-restore";
    const SECOND: &str = "fixture-rewind";
    let mut descriptor = None;
    let (handler, root) = initialized_handler_with_store(
        |d| {
            descriptor = Some(d.clone());
            open_migrated_for_tests(d)
        },
        |_| {},
    );
    let backup = root.join("store.sqlite");
    let here = root.join("here.sqlite");
    prefrontal_core_store::open_production_copy(
        here.to_str().unwrap(),
        AlfonsoCoreStore::open_cut_release,
    )
    .unwrap();
    seed(
        &backup,
        &[
            (
                "qs_deleted",
                "quick-session-00000000000000000000000000000002",
                Some("Old title"),
                1,
                0,
            ),
            (
                "qs_backup",
                "quick-session-00000000000000000000000000000004",
                None,
                2,
                0,
            ),
            (
                "qs_pending",
                "quick-session-00000000000000000000000000000003",
                None,
                4,
                0,
            ),
        ],
    );
    seed(
        &here,
        &[
            (
                "qs_kept",
                "quick-session-00000000000000000000000000000001",
                None,
                3,
                0,
            ),
            (
                "qs_pending",
                "quick-session-00000000000000000000000000000003",
                None,
                4,
                1,
            ),
        ],
    );
    Connection::open(&here)
        .unwrap()
        .execute(
            "INSERT INTO quick_session_names VALUES('quick-session-00000000000000000000000000000002','qs_deleted')",
            [],
        )
        .unwrap();

    let state = handler.state().unwrap();
    let store = &state.store;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let occipital = bind(
        &mut module,
        1300,
        Principal::Reserved {
            module_id: "occipital".into(),
        },
    )
    .await;
    let impostor = bind(&mut module, 1301, Principal::Direct).await;
    let occ =
        json!({"principal":"reserved:occipital", "surface":"management", "harness":"occipital"});
    let direct = json!({"principal":"direct", "surface":"management", "harness":"occipital"});
    assert_eq!(
        exchange(
            &mut module,
            occipital,
            &occ,
            METHOD,
            json!({"restore_run":FIRST})
        )
        .await["reply"]["code"],
        "unknown_restore_run"
    );
    for params in [json!({}), json!({"restore_run":""})] {
        assert_eq!(
            exchange(&mut module, occipital, &occ, METHOD, params).await["reply"]["code"],
            "invalid_params"
        );
    }
    pass(store, FIRST, false, Some(&here));
    let kept = exchange(
        &mut module,
        occipital,
        &occ,
        METHOD,
        json!({"restore_run":FIRST}),
    )
    .await;
    assert_eq!(
        kept["reply"]["result"],
        json!({"restore_run":FIRST,"this_computer":false,
        "kept":[{"session":"quick-session-00000000000000000000000000000001","runner":"broca","harness":"broca"}],
        "suppressed":[{"session":"quick-session-00000000000000000000000000000002","runner":"broca","harness":"broca"},
            {"session":"quick-session-00000000000000000000000000000003","runner":"broca","harness":"broca"}]})
    );
    let denied = exchange(
        &mut module,
        impostor,
        &direct,
        METHOD,
        json!({"restore_run":FIRST}),
    )
    .await;
    assert_eq!(denied["reply"]["code"], "occipital_required");
    module.shutdown().await;
    drop(state);
    drop(handler);

    let descriptor = descriptor.unwrap();
    let (handler, _) =
        initialized_handler_with_store(|_| open_migrated_for_tests(&descriptor), |_| {});
    let store = &handler.state().unwrap().store;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let occipital = bind(
        &mut module,
        1300,
        Principal::Reserved {
            module_id: "occipital".into(),
        },
    )
    .await;
    let again = exchange(
        &mut module,
        occipital,
        &occ,
        METHOD,
        json!({"restore_run":FIRST}),
    )
    .await;
    assert_eq!(again, kept);
    let conn = Connection::open(&backup).unwrap();
    for sql in [
        "UPDATE quick_sessions SET delete_step=1 WHERE id='qs_kept'",
        "DELETE FROM quick_sessions WHERE id='qs_kept'",
    ] {
        conn.execute(sql, []).unwrap();
        let reply = exchange(
            &mut module,
            occipital,
            &occ,
            METHOD,
            json!({"restore_run":FIRST}),
        )
        .await;
        assert_eq!(reply["reply"]["result"]["kept"], json!([]));
        assert_eq!(
            reply["reply"]["result"]["suppressed"],
            kept["reply"]["result"]["suppressed"]
        );
    }
    pass(store, SECOND, true, None);
    let empty = exchange(
        &mut module,
        occipital,
        &occ,
        METHOD,
        json!({"restore_run":SECOND}),
    )
    .await;
    assert_eq!(
        empty["reply"]["result"],
        json!({"restore_run":SECOND,"this_computer":true,"kept":[],"suppressed":[]})
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM restore_quick_sessions", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let unknown = exchange(
        &mut module,
        occipital,
        &occ,
        METHOD,
        json!({"restore_run":FIRST}),
    )
    .await;
    assert_eq!(unknown["reply"]["code"], "unknown_restore_run");
    module.shutdown().await;

    let samples = json!({"kept-and-suppressed":kept,"same-computer":empty,"unknown-restore-run":unknown,"not-chat-views":denied});
    let text = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    if let Some(output) = std::env::var_os("PREFRONTAL_RECORD_SESSION_KEPT_ON_RESTORE") {
        fs::write(output, &text).unwrap();
    } else {
        let file = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/session-kept-on-restore-v1/samples.json");
        assert_eq!(fs::read_to_string(file).unwrap(), text);
    }
}
