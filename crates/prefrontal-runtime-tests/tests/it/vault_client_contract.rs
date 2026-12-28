use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use base64::Engine as _;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialGetTarget, CredentialResolver,
    CredentialResolverError, CredentialResolverFuture,
};
use ed25519_dalek::{Signer, SigningKey};
use serde_json::{json, Value};

struct VaultTarget {
    signing_calls: AtomicUsize,
    refuse_signing: bool,
}

impl CredentialGetTarget for VaultTarget {
    fn credential_get<'a>(
        &'a self,
        handle: &'a str,
        min_ttl_ms: Option<u64>,
        force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            assert_eq!(handle, "test-capability");
            assert_eq!(min_ttl_ms, Some(500));
            assert!(force_refresh);
            Ok(
                json!({"payload": b"lab-key".as_slice(), "record_version": 7, "expires_at_ms": 1000}),
            )
        })
    }

    fn credential_get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            assert_eq!(credential_id, "apikey:lab");
            Ok(json!({"result": {"payload": b"lab-key".as_slice(), "record_version": 8}}))
        })
    }

    fn credential_status<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            assert_eq!(credential_id, "apikey:lab");
            Ok(json!({"ready": true, "record_version": 8, "stale_pending": false}))
        })
    }

    fn credential_sign<'a>(
        &'a self,
        credential_id: &'a str,
        payload: &'a [u8],
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            assert_eq!(credential_id, "signing:agent-assertion:1");
            assert_eq!(payload, b"assertion lab payload");
            let attempt = self.signing_calls.fetch_add(1, Ordering::SeqCst);
            if self.refuse_signing {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::AuthRequired,
                    "grant required",
                ));
            }
            if attempt == 0 {
                return Err(CredentialResolverError::transport("route reset"));
            }
            let key = SigningKey::from_bytes(&[7; 32]);
            let signature = key.sign(payload);
            Ok(json!({
                "signature_b64": base64::engine::general_purpose::STANDARD.encode(signature.to_bytes()),
                "key_id": "fe812c12f3ab4ce6", "algorithm": "ed25519"
            }))
        })
    }
}

#[tokio::test]
async fn published_client_reads_credentials_and_status_by_id() {
    let target = Arc::new(VaultTarget {
        signing_calls: AtomicUsize::new(0),
        refuse_signing: false,
    });
    let resolver = ClaustrumCredentialResolver::with_target(target, 2);
    let resolved = resolver
        .resolve("test-capability", Some(500), true)
        .await
        .unwrap();
    assert_eq!(resolved.expose(), b"lab-key");
    assert_eq!(resolved.record_version, "7");
    assert_eq!(resolved.expires_at_ms, Some(1000));
    let scoped = resolver.get_scoped("apikey:lab").await.unwrap();
    assert_eq!(scoped.expose(), b"lab-key");
    assert_eq!(scoped.record_version, "8");
    let status = resolver.status_scoped("apikey:lab").await.unwrap();
    assert!(status.ready);
    assert_eq!(status.record_version.as_deref(), Some("8"));
    assert!(!status.stale_pending);
}

#[tokio::test]
async fn published_client_signs_by_credential_id_and_preserves_bounded_retries() {
    let target = Arc::new(VaultTarget {
        signing_calls: AtomicUsize::new(0),
        refuse_signing: false,
    });
    let resolver = ClaustrumCredentialResolver::with_target(target.clone(), 2);
    let signed = resolver
        .sign("signing:agent-assertion:1", b"assertion lab payload")
        .await
        .unwrap();
    let signature: Vec<_> = (0..signed.signature_hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&signed.signature_hex[index..index + 2], 16).unwrap())
        .collect();
    SigningKey::from_bytes(&[7; 32])
        .verifying_key()
        .verify_strict(
            b"assertion lab payload",
            &ed25519_dalek::Signature::from_slice(&signature).unwrap(),
        )
        .unwrap();
    assert_eq!(target.signing_calls.load(Ordering::SeqCst), 2);

    let target = Arc::new(VaultTarget {
        signing_calls: AtomicUsize::new(0),
        refuse_signing: true,
    });
    let resolver = ClaustrumCredentialResolver::with_target(target.clone(), 2);
    let error = resolver
        .sign("signing:agent-assertion:1", b"assertion lab payload")
        .await
        .unwrap_err();
    assert_eq!(error.class, CredentialErrorClass::AuthRequired);
    assert_eq!(target.signing_calls.load(Ordering::SeqCst), 1);
}
