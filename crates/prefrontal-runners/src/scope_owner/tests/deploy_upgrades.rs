use super::*;

/// Remove Direct from a pinned older carrier list and update AFT's targets:
/// Claustrum and, for runner-hosted sessions, the session's own runner.
fn with_current_session_routes(
    mut carriers: Vec<ScopeCarrier>,
    harness: ScopeHarness,
) -> Vec<ScopeCarrier> {
    carriers = serde_json::from_value(crate::test_paths::current_sample_identity(
        &serde_json::to_value(carriers).unwrap(),
    ))
    .unwrap();
    carriers.retain(|carrier| carrier.principal != Principal::Direct);
    add_carrier_target(&mut carriers, AFT, CLAUSTRUM);
    if let Some(runner) = crate::scope_record::default_session_runner(harness) {
        add_carrier_target(&mut carriers, AFT, runner);
    }
    carriers
}

/// Earlier releases had no Colliculus carrier. Every session scope now
/// carries it, right after Cerebellum.
fn with_media_carrier(mut carriers: Vec<ScopeCarrier>) -> Vec<ScopeCarrier> {
    let media = targeted("colliculus", &[STRIATUM, CORE, CINGULATE]);
    if !carriers.contains(&media) {
        let at = carriers
            .iter()
            .position(|carrier| carrier.principal == reserved(CEREBELLUM))
            .map_or(carriers.len(), |index| index + 1);
        carriers.insert(at, media);
    }
    carriers
}

/// The harness of the live session scope `scope_ref`; flow and run scopes
/// are not session scopes and have none.
fn session_harness(fixture: &Fixture, scope_ref: &str) -> Option<ScopeHarness> {
    fixture
        .store()
        .list_live_session_scopes()
        .unwrap()
        .into_iter()
        .find(|row| row.scope_ref == scope_ref)
        .map(|row| row.harness)
}

/// The daemon closes routes whose carrier or target disappears. Only the
/// retired Direct carrier should lose routes when these records are updated.
fn drops_direct_and_preserves_other_routes(old: &[ScopeCarrier], new: &[ScopeCarrier]) -> bool {
    let old: Vec<ScopeCarrier> = serde_json::from_value(
        crate::test_paths::current_sample_identity(&serde_json::to_value(old).unwrap()),
    )
    .unwrap();
    !new.iter().any(|after| after.principal == Principal::Direct)
        && old
            .iter()
            .filter(|before| before.principal != Principal::Direct)
            .all(|before| {
                new.iter()
                    .filter(|after| after.principal == before.principal)
                    .any(|after| match (&before.targets, &after.targets) {
                        (_, None) => true,
                        (None, Some(_)) => false,
                        (Some(before), Some(after)) => before.iter().all(|t| after.contains(t)),
                    })
            })
}

#[tokio::test]
async fn a_deploy_adds_plexus_cingulate_to_live_head_and_worker_scopes_in_place() {
    let fixture = Fixture::new("plexus-cingulate-deploy");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("worker", "ses_head", Some("opencode"));
    fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
    let rows = fixture.store().list_live_session_scopes().unwrap();
    assert_eq!(rows.len(), 2);

    // The previous release's expected carrier list includes Cerebellum but
    // not Plexus's new Cingulate target.
    let mut previous: Vec<_> = rows
        .iter()
        .map(|row| {
            let mut record = scope_record(row, CORE);
            record.carriers = vec![
                bare(Principal::Direct),
                targeted(AFT, &[PLEXUS, CORE, CINGULATE]),
                targeted(PLEXUS, &[CORE]),
                targeted(CEREBELLUM, &[CINGULATE]),
            ];
            record
        })
        .collect();
    previous.sort_by(|left, right| left.scope_ref.cmp(&right.scope_ref));

    let port = CoexistingPort::new(&fixture);
    let seeded = port.scope_sync(1, previous.clone()).await.unwrap();
    assert!(seeded
        .results
        .iter()
        .all(|result| result.outcome == ScopeRecordOutcome::Created));

    let owner = port.owner(&fixture);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 2, .. }
    ));
    let updated: HashMap<_, _> = port
        .syncs
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .1
        .iter()
        .map(|record| (record.scope_ref.clone(), record.clone()))
        .collect();
    let daemon = port.daemon.lock().unwrap();
    assert_eq!(daemon.scopes.len(), 2, "both records remain live");
    assert_eq!(daemon.results.len(), 2);
    assert!(daemon
        .results
        .iter()
        .all(|result| result.outcome == ScopeRecordOutcome::Updated));
    for old in &previous {
        let new = updated.get(&old.scope_ref).unwrap();
        assert_eq!(new.scope_epoch, old.scope_epoch);
        assert_eq!(new.kind, old.kind);
        assert_eq!(new.parent, old.parent);
        assert_eq!(new.attributes, old.attributes);
        assert_eq!(
            new.carriers[1],
            targeted(PLEXUS, &[CORE, CINGULATE, STRIATUM]),
            "Plexus can now open its Cingulate approval-card route"
        );
        assert!(
            drops_direct_and_preserves_other_routes(&old.carriers, &new.carriers),
            "only Direct loses its previously admitted routes"
        );
    }
}

/// Entorhinal, the harness module and Basal are head-only. Both heads and
/// workers gain Colliculus and the current AFT targets without changing epochs.
#[tokio::test]
async fn a_deploy_adds_entorhinal_to_live_head_scopes_under_their_persisted_epochs() {
    let fixture = Fixture::new("entorhinal-head-carrier-deploy");
    for harness in ["opencode", "pi", "broca"] {
        fixture.add_head(
            &format!("head-{harness}"),
            harness,
            &format!("ses-{harness}"),
        );
    }
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.move_head("head-opencode", "ses-opencode-moved");
    fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
    for (harness, session) in [
        ("opencode", "ses-opencode-moved"),
        ("pi", "ses-pi"),
        ("broca", "ses-broca"),
    ] {
        fixture.launch(&format!("worker-{harness}"), session, Some(harness));
    }
    fixture.store().reconcile_session_scopes(7, WINDOW).unwrap();
    let rows = fixture.store().list_live_session_scopes().unwrap();
    assert_eq!(rows.len(), 6);
    let mut before_epochs: Vec<_> = rows
        .iter()
        .map(|row| (row.scope_ref.clone(), row.scope_epoch))
        .collect();
    before_epochs.sort();
    assert!(before_epochs.iter().any(|(_, epoch)| *epoch == 2));

    // This is the prior release's complete carrier list for either kind
    // of session. Pin it independently instead of deriving it from the
    // current builder, so the comparison catches a head-only carrier leaking
    // to workers as well as a missing carrier on heads.
    let mut previous: Vec<_> = rows
        .iter()
        .map(|row| {
            let first = if row.harness == ScopeHarness::Broca {
                bare(reserved(BROCA))
            } else {
                bare(Principal::Direct)
            };
            let mut record = scope_record(row, CORE);
            record.carriers = vec![
                first,
                targeted(AFT, &[PLEXUS, CORE, CINGULATE]),
                targeted(PLEXUS, &[CORE, CINGULATE, STRIATUM]),
                targeted(CEREBELLUM, &[CINGULATE]),
            ];
            record
        })
        .collect();
    previous.sort_by(|left, right| left.scope_ref.cmp(&right.scope_ref));

    let port = CoexistingPort::new(&fixture);
    let seeded = port.scope_sync(1, previous.clone()).await.unwrap();
    assert!(seeded
        .results
        .iter()
        .all(|result| result.outcome == ScopeRecordOutcome::Created));

    let owner = port.owner(&fixture);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 6, .. }
    ));
    let updated: HashMap<_, _> = port
        .syncs
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .1
        .iter()
        .map(|record| (record.scope_ref.clone(), record.clone()))
        .collect();
    let daemon = port.daemon.lock().unwrap();
    assert_eq!(daemon.scopes.len(), 6, "all records remain live");
    for old in &previous {
        let new = updated.get(&old.scope_ref).unwrap();
        assert_eq!(new.scope_epoch, old.scope_epoch);
        assert_eq!(new.kind, old.kind);
        assert_eq!(new.parent, old.parent);
        assert_eq!(new.attributes, old.attributes);
        let mut expected_carriers = with_media_carrier(old.carriers.clone());
        if old.kind == ScopeKind::Head {
            expected_carriers.push(targeted("entorhinal", &[CINGULATE]));
            expected_carriers.push(targeted("thalamus-harness", &["magic-context"]));
            expected_carriers.push(targeted("basal", &[AFT]));
            assert!(daemon.results.iter().any(|result| {
                result.scope_ref == old.scope_ref && result.outcome == ScopeRecordOutcome::Updated
            }));
        }
        assert_eq!(
            new.carriers,
            with_current_session_routes(
                expected_carriers,
                session_harness(&fixture, &old.scope_ref).unwrap()
            ),
            "{}",
            old.scope_ref
        );
        assert!(
            drops_direct_and_preserves_other_routes(&old.carriers, &new.carriers),
            "only Direct loses its previously admitted routes"
        );
    }
    let mut after_epochs: Vec<_> = fixture
        .store()
        .list_live_session_scopes()
        .unwrap()
        .into_iter()
        .map(|row| (row.scope_ref, row.scope_epoch))
        .collect();
    after_epochs.sort();
    assert_eq!(after_epochs, before_epochs, "the deploy bumps no epoch");
}

/// What a deploy sends for sessions that were live before unbound scopes
/// carried Cerebellum. Core restarts, reads the same stored epochs and
/// sends the full set: every record keeps its epoch, kind, parent and
/// attributes. The daemon changes the scope in place, so only Direct routes
/// close; bumping the epoch would close every route on the old scope.
#[tokio::test]
async fn a_deploy_adds_the_cerebellum_carrier_to_live_scopes_under_their_persisted_epochs() {
    use crate::consent_client::{
        tests::{provider, FixtureTransport},
        ConsentClient,
    };
    let mut fixture = Fixture::new("cerebellum-deploy");
    for harness in ["opencode", "pi", "broca"] {
        fixture.add_head(
            &format!("head-{harness}"),
            harness,
            &format!("ses-{harness}"),
        );
    }
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    // One head has moved once, so not every persisted epoch is 1.
    fixture.move_head("head-opencode", "ses-opencode-moved");
    fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
    for (harness, session) in [
        ("opencode", "ses-opencode-moved"),
        ("pi", "ses-pi"),
        ("broca", "ses-broca"),
    ] {
        fixture.launch(&format!("worker-{harness}"), session, Some(harness));
    }
    fixture.store().reconcile_session_scopes(7, WINDOW).unwrap();
    let epochs = |fixture: &Fixture| -> Vec<(String, u64)> {
        let mut rows: Vec<(String, u64)> = fixture
            .store()
            .list_live_session_scopes()
            .unwrap()
            .into_iter()
            .map(|row| (row.scope_ref, row.scope_epoch))
            .collect();
        rows.sort();
        rows
    };
    let before = epochs(&fixture);
    assert_eq!(before.len(), 6);
    assert!(before.iter().any(|(_, epoch)| *epoch == 2));

    // The carrier lists the previous release sent, hard-coded rather than
    // built by `scope_carriers` so a change there cannot move the old
    // side of the comparison. `old_unbound`: any scope with no consent
    // provider selected. `old_cingulate_head`: a head once Cingulate was
    // selected as its consent provider.
    let old_unbound = |first: &str| -> Vec<ScopeCarrier> {
        serde_json::from_str(&format!(
            r#"[{first},{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":["plexus","prefrontal-core","cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core"]}}]"#
        ))
        .unwrap()
    };
    let old_cingulate_head = |first: &str| -> Vec<ScopeCarrier> {
        serde_json::from_str(&format!(
            r#"[{first},{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":["plexus","prefrontal-core","cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"entorhinal"}},"targets":["cingulate"]}}]"#
        ))
        .unwrap()
    };
    let cerebellum = targeted("cerebellum", &["cingulate"]);

    for selected in [None, Some("cingulate")] {
        fixture.reopen();
        let port = Arc::new(FakePort::default());
        let mut owner = fixture.owner(&port);
        if let Some(selected) = selected {
            let wire = Arc::new(FixtureTransport::default());
            *wire.catalog.lock().unwrap() = Ok(vec![provider(selected)]);
            owner = owner.with_consent_client(Arc::new(
                ConsentClient::new(fixture.store().clone(), wire).unwrap(),
            ));
        }
        assert!(matches!(
            owner.sync_once(1_000).await,
            SyncOutcome::Sent { scopes: 6, .. }
        ));
        let (_, sent) = port.calls().pop().unwrap();
        for row in fixture.store().list_live_session_scopes().unwrap() {
            let record = sent
                .iter()
                .find(|record| record.scope_ref == row.scope_ref)
                .unwrap();
            let first = if row.harness == ScopeHarness::Broca {
                r#"{"principal":{"kind":"reserved","module_id":"broca"}}"#
            } else {
                r#"{"principal":{"kind":"direct"}}"#
            };
            let old = match (row.kind, selected) {
                (SessionScopeKind::Head, Some(_)) => old_cingulate_head(first),
                _ => old_unbound(first),
            };
            // The previous release's record: same everything but carriers.
            let mut previous = scope_record(&row, CORE);
            previous.carriers = old.clone();
            let mut expected = previous.clone();
            if !old.contains(&cerebellum) {
                expected.carriers[2] = targeted(PLEXUS, &[CORE, CINGULATE, STRIATUM]);
                expected.carriers.push(cerebellum.clone());
            }
            expected.carriers = with_media_carrier(expected.carriers);
            let entorhinal = targeted("entorhinal", &[CINGULATE]);
            if row.kind == SessionScopeKind::Head && !old.contains(&entorhinal) {
                expected.carriers.push(entorhinal);
            }
            // Neither earlier release carried the harness module, so every
            // head gains it before Basal.
            let harness = targeted("thalamus-harness", &["magic-context"]);
            if row.kind == SessionScopeKind::Head {
                expected.carriers.push(harness.clone());
                expected.carriers.push(targeted("basal", &[AFT]));
            }
            expected.carriers = with_current_session_routes(expected.carriers, row.harness);
            assert_eq!(record, &expected, "{:?} {:?}", row.kind, row.harness);
            assert!(
                drops_direct_and_preserves_other_routes(&previous.carriers, &record.carriers),
                "only Direct loses its previously admitted routes"
            );
            if (row.kind, selected) == (SessionScopeKind::Head, Some("cingulate")) {
                let mut expected = previous.clone();
                expected.carriers = with_media_carrier(expected.carriers);
                expected.carriers.push(harness);
                expected.carriers.push(targeted("basal", &[AFT]));
                expected.carriers = with_current_session_routes(expected.carriers, row.harness);
                assert_eq!(
                    record, &expected,
                    "a head bound to Cingulate already carried Cerebellum there; \
                     only the Colliculus, harness and Basal carriers are new"
                );
            }
        }
        assert_eq!(epochs(&fixture), before, "the deploy bumps no epoch");
    }
}

/// A deploy upgrades live scopes without changing their epochs or closing
/// non-Direct head routes. Only session heads gain the harness and Basal carriers.
/// Heads and workers both gain Colliculus and the current AFT targets;
/// the ephemeral run record stays byte-identical.
#[tokio::test]
async fn a_deploy_adds_the_harness_carrier_to_live_head_scopes_only() {
    let fixture = Fixture::new("harness-head-carrier-deploy");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.add_head("head-pi", "pi", "ses-pi");
    fixture.add_head("head-broca", "broca", "ses-broca");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    // One head has moved once, so not every persisted epoch is 1.
    fixture.move_head("head-pi", "ses-pi-moved");
    fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
    for (harness, session) in [
        ("opencode", "ses_head"),
        ("pi", "ses-pi-moved"),
        ("broca", "ses-broca"),
    ] {
        fixture.launch(&format!("worker-{harness}"), session, Some(harness));
    }
    fixture.store().reconcile_session_scopes(7, WINDOW).unwrap();
    let run = insert_run(&fixture, "harness-run", 331_000);
    fixture.store().start_run_scope(&run.run_id).unwrap();
    let epochs = |fixture: &Fixture| -> Vec<(String, u64)> {
        let mut rows: Vec<(String, u64)> = fixture
            .store()
            .list_live_session_scopes()
            .unwrap()
            .into_iter()
            .map(|row| (row.scope_ref, row.scope_epoch))
            .collect();
        rows.sort();
        rows
    };
    let before_epochs = epochs(&fixture);
    assert_eq!(before_epochs.len(), 6);
    assert!(before_epochs.iter().any(|(_, epoch)| *epoch == 2));
    let rows = fixture.store().list_live_session_scopes().unwrap();

    // The run scope comes from the current set; its builder does not use
    // session carriers.
    let first = CoexistingPort::new(&fixture);
    let first_owner = first.owner(&fixture);
    assert!(matches!(
        first_owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 7, .. }
    ));
    drop(first_owner);
    let current = first.syncs.lock().unwrap().last().unwrap().1.clone();

    // The previous release's session carrier lists, hard-coded rather
    // than built by `scope_carriers` so a change there cannot move the
    // old side of the comparison.
    let old_head = |first: &str| -> Vec<ScopeCarrier> {
        serde_json::from_str(&format!(
            r#"[{first},{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":["plexus","prefrontal-core","cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"entorhinal"}},"targets":["cingulate"]}}]"#
        ))
        .unwrap()
    };
    let old_worker = |first: &str| -> Vec<ScopeCarrier> {
        serde_json::from_str(&format!(
            r#"[{first},{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":["plexus","prefrontal-core","cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}}]"#
        ))
        .unwrap()
    };
    let previous: Vec<ScopeRecord> = current
        .iter()
        .map(|record| {
            let mut record = record.clone();
            if let Some(row) = rows.iter().find(|row| row.scope_ref == record.scope_ref) {
                let first = if row.harness == ScopeHarness::Broca {
                    r#"{"principal":{"kind":"reserved","module_id":"broca"}}"#
                } else {
                    r#"{"principal":{"kind":"direct"}}"#
                };
                record.carriers = match row.kind {
                    SessionScopeKind::Head => old_head(first),
                    SessionScopeKind::Worker => old_worker(first),
                };
            }
            record
        })
        .collect();
    let is_session_head = |record: &ScopeRecord| {
        rows.iter()
            .any(|row| row.scope_ref == record.scope_ref && row.kind == SessionScopeKind::Head)
    };
    let count = |predicate: &dyn Fn(&ScopeRecord) -> bool| {
        previous.iter().filter(|record| predicate(record)).count()
    };
    assert_eq!(count(&|record| is_session_head(record)), 3);
    assert_eq!(count(&|record| record.kind == ScopeKind::Worker), 3);
    assert_eq!(count(&|record| record.kind == ScopeKind::Ephemeral), 1);

    let port = CoexistingPort::new(&fixture);
    let seeded = port.scope_sync(1, previous.clone()).await.unwrap();
    assert!(seeded
        .results
        .iter()
        .all(|result| result.outcome == ScopeRecordOutcome::Created));
    let owner = port.owner(&fixture);
    assert!(matches!(
        owner.sync_once(2_000).await,
        SyncOutcome::Sent { scopes: 7, .. }
    ));
    let sent = port.syncs.lock().unwrap().last().unwrap().1.clone();
    let daemon = port.daemon.lock().unwrap();
    assert_eq!(daemon.scopes.len(), 7, "every record remains live");
    let harness = targeted("thalamus-harness", &["magic-context"]);
    for old in &previous {
        let new = sent
            .iter()
            .find(|record| record.scope_ref == old.scope_ref)
            .unwrap();
        let outcome = daemon
            .results
            .iter()
            .find(|result| result.scope_ref == old.scope_ref)
            .unwrap()
            .outcome
            .clone();
        if is_session_head(old) {
            let mut expected = old.clone();
            expected.carriers = with_media_carrier(expected.carriers);
            expected.carriers.push(harness.clone());
            expected.carriers.push(targeted("basal", &[AFT]));
            expected.carriers = with_current_session_routes(
                expected.carriers,
                session_harness(&fixture, &old.scope_ref).unwrap(),
            );
            assert_eq!(new, &expected, "{}", old.scope_ref);
            assert_eq!(outcome, ScopeRecordOutcome::Updated, "{}", old.scope_ref);
            assert!(
                drops_direct_and_preserves_other_routes(&old.carriers, &new.carriers),
                "only Direct loses its previously admitted routes"
            );
        } else if let Some(harness) = session_harness(&fixture, &old.scope_ref) {
            // Workers gain the shared session routes, not the head-only ones.
            let mut expected = old.clone();
            expected.carriers =
                with_current_session_routes(with_media_carrier(expected.carriers), harness);
            assert_eq!(new, &expected, "{}", old.scope_ref);
        } else {
            // The seeded run record came from the current builder, so a byte
            // comparison alone cannot catch a session carrier leaking into it.
            assert!(new
                .carriers
                .iter()
                .all(|carrier| carrier.principal != reserved("colliculus")));
            assert_eq!(
                serde_json::to_string(new).unwrap(),
                serde_json::to_string(old).unwrap(),
                "{:?} {} must be byte-identical to the previous release",
                old.kind,
                old.scope_ref
            );
            assert_ne!(outcome, ScopeRecordOutcome::Updated, "{}", old.scope_ref);
        }
    }
    drop(daemon);
    assert_eq!(epochs(&fixture), before_epochs, "the deploy bumps no epoch");
}
