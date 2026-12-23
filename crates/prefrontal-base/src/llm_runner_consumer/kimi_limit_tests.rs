use super::*;

pub const CREDENTIAL: &str = "apikey:anthropic:work";

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/broca-kimi-limit-class-v1/",
            $name
        )) as &[u8]
    };
}

pub const PAIRS: [(&[u8], &[u8]); 6] = [
    (
        sample!("before.five-hour.run-status.json"),
        sample!("after.five-hour.run-status.json"),
    ),
    (
        sample!("before.five-hour.run-result.json"),
        sample!("after.five-hour.run-result.json"),
    ),
    (
        sample!("before.billing-membership.run-status.json"),
        sample!("after.billing-membership.run-status.json"),
    ),
    (
        sample!("before.billing-membership.run-result.json"),
        sample!("after.billing-membership.run-result.json"),
    ),
    (
        sample!("before.billing-pricing.run-status.json"),
        sample!("after.billing-pricing.run-status.json"),
    ),
    (
        sample!("before.billing-pricing.run-result.json"),
        sample!("after.billing-pricing.run-result.json"),
    ),
];

pub fn error(bytes: &[u8]) -> Value {
    let envelope: Value = serde_json::from_slice(bytes).unwrap();
    envelope["result"]["error"].clone()
}

pub fn status(bytes: &[u8]) -> LlmRunnerStatusSnapshot {
    parse_envelope::<RunStatusEnvelope>("run.status", bytes)
        .map(status_snapshot_from_envelope)
        .unwrap()
}

#[cfg(test)]
struct CapturedReply(&'static [u8]);

#[cfg(test)]
impl RawCallTransport for CapturedReply {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            match request["method"].as_str().unwrap() {
                "role.describe" => {
                    Ok(crate::broca_media_samples::bytes("on-describe.jsonl").to_vec())
                }
                "run.status" | "run.result" => Ok(self.0.to_vec()),
                method => panic!("unexpected captured-reply request {method}"),
            }
        })
    }
}

#[cfg(test)]
#[tokio::test]
async fn kimi_limit_samples_pass_scoped_unscoped_and_prompt_rpc_decoders() {
    for (before, after) in PAIRS {
        for bytes in [before, after] {
            let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                CapturedReply(bytes),
            ));
            let root = Path::new("/synthetic");
            let scope = subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Direct,
                "sample",
                Some(2),
            );
            let expected = error(bytes);
            for decoded in [
                consumer
                    .status_snapshot(root, "sample", Some("sample-run"))
                    .await
                    .unwrap(),
                consumer
                    .status_snapshot_in(root, "sample", Some("sample-run"), Some(&scope))
                    .await
                    .unwrap(),
                consumer
                    .prompt_status_snapshot(root, "sample")
                    .await
                    .unwrap(),
                consumer
                    .run_or_session_status_snapshot(root, "sample", Some("sample-run"))
                    .await
                    .unwrap(),
            ] {
                assert_eq!(decoded.error.as_ref(), Some(&expected));
                assert_eq!(decoded.state, Some(LlmRunnerLineageRunState::Error));
            }
            let body: Value = serde_json::from_slice(bytes).unwrap();
            if let Some(run) = body["result"]["run_id"].as_str() {
                for result in [
                    consumer.run_result(root, "sample", run).await.unwrap(),
                    consumer
                        .run_result_in(root, "sample", run, Some(&scope))
                        .await
                        .unwrap(),
                ] {
                    assert_eq!(result.error.as_ref(), Some(&expected));
                    assert_eq!(result.state, LlmRunnerLineageRunState::Error);
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn kimi_limit_samples_decode_and_scope_quota_without_inventing_a_reset() {
    for (before, after) in PAIRS {
        let old = error(before);
        let new = error(after);
        let mut expected = old.clone();
        expected["class"] = json!("transient");
        expected["provider_code"] = json!("account_limit_exhausted");
        expected["credential_id"] = json!(CREDENTIAL);
        assert_eq!(expected, new);
        assert!(broca_quota_exhaustion(&old, 1_000).is_none());
        assert!(pool_key_wall(&old, Some("apikey:anthropic:other"), 1_000, 60_000).is_none());
        let key_wall = pool_key_wall(&new, Some("apikey:anthropic:other"), 1_000, 60_000).unwrap();
        assert_eq!(key_wall.credential_id, CREDENTIAL);
        assert_eq!(key_wall.until_ms, 61_000);
        assert_eq!(key_wall.kind, quota::POOL_KEY_BILLING_EXHAUSTED);
        let quota = broca_quota_exhaustion(&new, 1_000).unwrap();
        assert_eq!(quota.class.as_deref(), Some("transient"));
        assert_eq!(
            quota.provider_code.as_deref(),
            Some("account_limit_exhausted")
        );
        assert_eq!(quota.status, Some(403));
        assert_eq!(quota.account_ref.as_deref(), Some(CREDENTIAL));
        assert_eq!(quota.credential_id.as_deref(), Some(CREDENTIAL));
        assert!(quota.account_scoped);
        assert!(
            !quota.is_billing_wall(),
            "a billing-cycle usage limit is quota, not credit"
        );
        assert_eq!(quota.resets_at_ms, None);
        assert_eq!(quota.provider_outcome().unwrap().resets_at_ms, None);
        let snapshot = status(after);
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
        assert_eq!(snapshot.auth_selection.as_deref(), Some(CREDENTIAL));
        assert_eq!(snapshot.error.as_ref(), Some(&new));
        let body: Value = serde_json::from_slice(after).unwrap();
        if body["result"].get("run_id").is_some() {
            let result: LlmRunnerRunResult = parse_envelope("run.result", after).unwrap();
            assert_eq!(result.state, LlmRunnerLineageRunState::Error);
            assert_eq!(result.error.as_ref(), Some(&new));
        }
        let lineage: LlmRunnerLineageError = serde_json::from_value(new.clone()).unwrap();
        let harvested = serde_json::to_value(lineage).unwrap();
        assert_eq!(harvested["credential_id"], CREDENTIAL);
        let fallback_quota = broca_quota_exhaustion(&harvested, 1_000).unwrap();
        assert!(fallback_quota.account_scoped);
        assert_eq!(
            fallback_quota
                .provider_outcome()
                .unwrap()
                .credential_id
                .as_deref(),
            Some(CREDENTIAL)
        );
        let unit = json!({"type":"error", "error":new});
        assert!(matches!(
            map_control_unit_to_canonical_events("sample", &unit, false).as_slice(),
            [CanonicalEvent::SessionActivity { .. }]
        ));
        assert!(provider_billing_wall_update(
            &quota,
            "kimi-for-coding",
            "kimi-for-coding/k3".into(),
            "kimi-for-coding/k3".into(),
            1_000
        )
        .is_none());
    }
}
