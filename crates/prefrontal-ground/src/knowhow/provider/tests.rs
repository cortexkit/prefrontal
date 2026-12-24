use super::*;
use crate::core_config::applied::fixtures::view;
use cortexkit_claustrum_client::{CredentialResolverError, CredentialResolverFuture};
use serde_json::json;

fn remote_config() -> Value {
    json!({"knowhow": {
        "provider": "openai-compatible",
        "model": "embedding-model",
        "endpoint": "https://example.invalid/embeddings",
        "api_key": {"vault_ref": "apikey:ranker"},
        "max_input_tokens": 4096
    }})
}

#[test]
fn reads_live_user_settings_and_applies_only_the_stamped_project_opt_out() {
    let settings = AppliedSettings::new();
    let read = |project| ProviderSettings::for_search(Some(&settings), project);
    settings.publish(view(None, None));
    assert!(matches!(read(None), ProviderSettings::Synapse));

    settings.publish(view(
        None,
        Some(("private", json!({"knowhow": {"semantic_ranking": false}}))),
    ));
    settings.publish(view(
        None,
        Some(("other", json!({"knowhow": {"semantic_ranking": true}}))),
    ));
    assert!(matches!(read(Some("missing")), ProviderSettings::Off));
    assert!(matches!(read(Some("private")), ProviderSettings::Off));
    assert!(matches!(read(Some("other")), ProviderSettings::Synapse));

    settings.publish(view(Some(remote_config()), None));
    assert!(matches!(read(Some("private")), ProviderSettings::Off));
    assert!(matches!(
        read(Some("other")),
        ProviderSettings::OpenAiCompatible(_)
    ));

    settings.publish(view(Some(json!({"knowhow": {"provider": "off"}})), None));
    assert!(matches!(read(Some("other")), ProviderSettings::Off));
    assert!(matches!(read(None), ProviderSettings::Off));
}

#[test]
fn openai_identity_has_every_vector_input_but_no_vault_reference() {
    let config = remote_config();
    let remote = OpenAiSettings::from_config(&config["knowhow"]).unwrap();
    let dims = NonZeroUsize::new(1024).unwrap();
    let identity = remote.model_identity(dims);
    assert_eq!(
        serde_json::to_value(&identity).unwrap(),
        json!({
            "provider": "openai-compatible",
            "model": "embedding-model",
            "endpoint": "https://example.invalid/embeddings",
            "input_type": "text",
            "query_instruction": "Instruct: Given a question about how to do a task in a software project, find the how-to guide that answers it\nQuery: ",
            "chunking_version": 1,
            "truncation": 4096,
            "dimensions": 1024
        })
    );
    assert_ne!(
        identity,
        remote.model_identity(NonZeroUsize::new(384).unwrap())
    );

    let mut changed = config["knowhow"].clone();
    changed["api_key"] = json!({"vault_ref": "apikey:another-key"});
    let changed = OpenAiSettings::from_config(&changed).unwrap();
    assert_eq!(identity, changed.model_identity(dims));
}

struct Vault {
    refuse: bool,
}

impl CredentialResolver for Vault {
    fn resolve<'a>(
        &'a self,
        _raw_handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("an API key must use the scoped vault read")
    }

    fn get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        assert_eq!(credential_id, "apikey:ranker");
        Box::pin(async move {
            if self.refuse {
                return Err(CredentialResolverError::transport(
                    "sentinel-key-in-vault-error",
                ));
            }
            Ok(ResolvedCredential::new(
                b"vault-only-key".to_vec(),
                "1".into(),
                None,
            ))
        })
    }
}

#[tokio::test]
async fn reads_only_the_scoped_vault_record_and_drops_raw_error_detail() {
    let config = remote_config();
    let remote = OpenAiSettings::from_config(&config["knowhow"]).unwrap();
    assert_eq!(
        remote
            .read_key(&Vault { refuse: false })
            .await
            .unwrap()
            .expose(),
        b"vault-only-key"
    );
    assert!(remote.read_key(&Vault { refuse: true }).await.is_none());
}

fn lane(id: &str, fingerprint: &str, enabled: bool) -> SynapseLane {
    SynapseLane {
        id: id.into(),
        fingerprints: vec![fingerprint.into()],
        serving_enabled: enabled,
        default_for_task: None,
        max_input_tokens: NonZeroUsize::new(8192),
        inline_budget: Default::default(),
    }
}

#[test]
fn synapse_legacy_selection_skips_neural_engine_and_uses_the_embedding_fingerprint_and_epoch() {
    let mut lanes = [
        lane("qwen3-embedding-0.6b-metal", "wire:metal", true),
        lane("gte-reranker-modernbert-base-cuda", "wire:rr-cuda", true),
        lane("gte-reranker-modernbert-base-metal", "wire:rr-metal", false),
        lane("qwen3-embedding-0.6b-ane", "wire:ane", true),
    ];
    let selected = SynapseSettings::select(12, &lanes).unwrap();
    assert_eq!(selected.embedding.max_input_tokens.get(), 8192);
    assert_eq!(
        selected.rerank.as_ref().unwrap().id,
        "gte-reranker-modernbert-base-cuda"
    );
    assert_eq!(
        serde_json::to_value(selected.model_identity()).unwrap(),
        json!({
            "provider": "synapse",
            "lane_id": "qwen3-embedding-0.6b-metal",
            "fingerprint": "wire:metal",
            "table_epoch": 12,
            "chunking_version": 1
        })
    );
    let identity = selected.model_identity();
    assert_ne!(
        identity,
        SynapseSettings::select(13, &lanes)
            .unwrap()
            .model_identity()
    );
    lanes[0].fingerprints.push("ambiguous".into());
    assert!(SynapseSettings::select(12, &lanes).is_none());
    lanes[0].fingerprints.pop();
    lanes[0].serving_enabled = false;
    assert!(
        SynapseSettings::select(12, &lanes).is_none(),
        "the Neural Engine lane is never a fallback"
    );
}
