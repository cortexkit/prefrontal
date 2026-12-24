use crate::rich_ui_carrier::{SessionTool, VIEW_TAG};
use crate::scope_owner::awaited_work_carriers::tests::{plan, plans, record, viewer_catalog, CORE};
use crate::scope_owner::awaited_work_carriers::*;
use crate::scope_owner::tests::{FakePort, Fixture};
use crate::scope_owner::*;
use crate::scope_record::targeted;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use subc_client_rs::HandlerOutcome;
use subc_protocol::scope::ScopeKind;
use subc_protocol::scope::ScopeStamp;

async fn call(fixture: &Fixture, scope: Option<&ScopeStamp>, request: Value) -> Value {
    match crate::awaited_work::serve(
        request["method"].as_str(),
        &serde_json::to_vec(&request).unwrap(),
        crate::awaited_work::Route {
            principal: Some(&reserved("viewer")),
            scope,
            module_id: CORE,
        },
        fixture.store(),
        100,
    )
    .await
    .unwrap()
    {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        error => panic!("awaited work {request} did not succeed: {error:?}"),
    }
}

#[tokio::test]
async fn revocation_leaves_other_targets_and_an_open_item_finishable_on_any_route() {
    let fixture = Fixture::new("awaited-work-revoke");
    fixture.add_head("head", "broca", "ses_head");
    let plans = plans(
        &fixture,
        &["viewer"],
        vec![SessionTool::new("charts", "plot", &[VIEW_TAG])],
    );
    let port = Arc::new(FakePort::default());
    *port.catalog.lock().unwrap() = Some(Ok(vec![viewer_catalog()]));
    let owner = fixture.owner(&port).with_session_tools_port(plans.clone());
    assert!(matches!(
        owner.sync_once(100).await,
        SyncOutcome::Sent { .. }
    ));
    let calls = port.calls();
    let before = record(&calls[0].1, ScopeKind::Head);
    assert_eq!(
        find_carrier(&before.carriers, Some("viewer")),
        Some(&targeted("viewer", &["broca", "charts", CORE]))
    );
    let stamp = ScopeStamp::new(
        reserved(CORE),
        before.scope_ref.clone(),
        before.scope_epoch,
        ScopeKind::Head,
    );
    call(
        &fixture,
        None,
        json!({"method":"awaited_work.sync", "params":{"instance":"one","open":[]}}),
    )
    .await;
    let opened = call(&fixture, Some(&stamp), json!({"method":"awaited_work.open", "params":{"instance":"one","key":"job","label":"job"}})).await;
    assert_eq!(opened["item"]["state"], "open");

    *plans.head.lock().unwrap() = plan(&[]);
    *port.catalog.lock().unwrap() = Some(Err("catalog offline".into()));
    assert!(matches!(
        owner.sync_once(101).await,
        SyncOutcome::Sent { .. }
    ));
    let calls = port.calls();
    let after = record(&calls[1].1, ScopeKind::Head);
    let mut expected = before.clone();
    expected
        .carriers
        .iter_mut()
        .find(|c| c.principal == reserved("viewer"))
        .unwrap()
        .targets = Some(vec!["broca".into(), "charts".into()]);
    assert_eq!(after, &expected);
    let listed = call(
        &fixture,
        None,
        json!({"method":"awaited_work.list", "params":{}}),
    )
    .await;
    assert_eq!(listed["items"], json!([opened["item"]]));

    let finish = |summary| json!({"method":"awaited_work.finish", "params":{"instance":"one","key":"job","outcome":"done","summary":summary}});
    let done = call(&fixture, None, finish("ready")).await;
    assert_eq!(done["item"]["state"], "done");
    let other = ScopeStamp::new(reserved(CORE), "another-session", 1, ScopeKind::Worker);
    assert_eq!(
        call(&fixture, Some(&other), finish("not the first result")).await,
        done
    );
    let db = rusqlite::Connection::open(fixture.path()).unwrap();
    // The finished item is the durable result; a replay must not overwrite
    // its summary, mark it delivered, or queue a second result.
    let mut pending = db.prepare("SELECT owner_id, summary FROM awaited_work
        WHERE module_id='viewer' AND state='done' AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL").unwrap();
    let results = pending
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(results, vec![(before.scope_ref.clone(), "ready".into())]);
}
