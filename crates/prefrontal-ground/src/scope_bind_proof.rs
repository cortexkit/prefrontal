//! Reply-only head credentials, published through daemon-owned idle admission.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;
use zeroize::{Zeroize, Zeroizing};

use crate::host_scope::HarnessKind;
use crate::host_scope::ScopeIdentity;

pub const OP: &str = "session.scope_register";
pub const UNAVAILABLE: &str = "scope_register_unavailable";
pub use subc_protocol::error_codes::SCOPE_EPOCH_IN_USE as EPOCH_IN_USE;

pub use subc_protocol::manifest::{
    CAP_SCOPE_BIND_PROOF_V1, CAP_SCOPE_BIND_PROOF_V2, CAP_SCOPE_REPLACE_IF_IDLE_V1,
};

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
pub enum BindProofSupport {
    #[serde(rename = "v1")]
    V1,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterRequest {
    pub harness: HarnessKind,
    pub session: String,
    #[serde(default)]
    pub bind_proof: Option<BindProofSupport>,
    // Older clients may still send this field. It does not grant registration authority.
    #[serde(default)]
    pub previous_bind_proof: Option<BindProof>,
}

/// Read from each connection's HELLO_ACK, never inferred from a version or a
/// previous connection. Test callers can supply an explicit capability list.
#[derive(Debug, Default, Clone, Copy)]
pub struct Capabilities {
    pub bind_proof: bool,
    pub replace_if_idle: bool,
}

impl Capabilities {
    pub fn from_advertised(capabilities: &[String]) -> Self {
        Self {
            bind_proof: capabilities.iter().any(|c| c == CAP_SCOPE_BIND_PROOF_V2),
            replace_if_idle: capabilities
                .iter()
                .any(|c| c == CAP_SCOPE_REPLACE_IF_IDLE_V1),
        }
    }

    pub fn protects(self, host: Option<BindProofSupport>) -> bool {
        self.bind_proof && self.replace_if_idle && host == Some(BindProofSupport::V1)
    }
}

/// The host's secret, returned on issuance. Only its
/// verifier is stored or sent to the daemon. Debug always redacts the secret.
#[derive(Deserialize, Serialize)]
#[serde(transparent)]
pub struct BindProof(String);

impl Drop for BindProof {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for BindProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Debug, Serialize)]
pub struct RegisterReply {
    #[serde(flatten)]
    pub scope: ScopeIdentity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_proof: Option<BindProof>,
}

#[derive(Debug)]
pub struct BindProofMaterial {
    pub proof: BindProof,
    pub sha256: String,
}

impl BindProofMaterial {
    pub fn mint() -> Result<Self, ErrorBody> {
        let mut bytes = Zeroizing::new([0u8; 32]);
        OsRng.try_fill_bytes(bytes.as_mut()).map_err(|_| {
            ErrorBody::new(
                UNAVAILABLE,
                "head scope registration randomness unavailable",
            )
        })?;
        Ok(Self::from_bytes(&bytes))
    }

    fn from_bytes(bytes: &[u8; 32]) -> Self {
        let encoded = URL_SAFE_NO_PAD.encode(bytes);
        let sha256 = format!("{:x}", Sha256::digest(bytes));
        Self {
            proof: BindProof(encoded),
            sha256,
        }
    }
}

pub fn unavailable() -> ErrorBody {
    ErrorBody::new(
        UNAVAILABLE,
        "head scope registration requires daemon-supported atomic idle-epoch replacement",
    )
}

pub fn unavailable_error<E>(_: E) -> ErrorBody {
    unavailable()
}

/// Preserve the terminal daemon code without echoing selector or control-body
/// details, which may contain the registering host's credential.
pub fn epoch_in_use() -> ErrorBody {
    ErrorBody::new(EPOCH_IN_USE, "a live host holds this head session")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bind_proof_hash_vector_hashes_decoded_bytes_not_base64_text() {
        let material = BindProofMaterial::from_bytes(&std::array::from_fn(|i| i as u8));
        // Python uses independent base64 and SHA-256 implementations for this vector.
        let output = std::process::Command::new("python3").args(["-c",
            "import base64,hashlib; b=bytes(range(32)); print(base64.urlsafe_b64encode(b).decode().rstrip('=')); print(hashlib.sha256(b).hexdigest())"
        ]).output().expect("python3 vector oracle");
        assert!(output.status.success());
        let expected = String::from_utf8(output.stdout).unwrap();
        let mut lines = expected.lines();
        assert_eq!(material.proof.0, lines.next().unwrap());
        assert_eq!(material.sha256, lines.next().unwrap());
        assert_eq!(material.proof.0.len(), 43);
        assert_eq!(material.sha256.len(), 64);
    }

    #[test]
    fn bind_proofs_are_os_random_and_debug_is_redacted() {
        let first = BindProofMaterial::mint().unwrap();
        let second = BindProofMaterial::mint().unwrap();
        assert_ne!(first.sha256, second.sha256);
        assert!(!format!("{first:?}").contains(&first.proof.0));
        assert_eq!(URL_SAFE_NO_PAD.decode(&first.proof.0).unwrap().len(), 32);
    }

    #[test]
    fn registration_reply_debug_and_captured_logs_never_contain_the_proof() {
        use std::fmt::Write;
        let material = BindProofMaterial::mint().unwrap();
        let proof = material.proof.0.clone();
        let reply = RegisterReply {
            scope: ScopeIdentity {
                owner: subc_protocol::Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                scope_ref: "0123456789abcdef0123456789abcdef".into(),
                scope_epoch: 2,
            },
            bind_proof: Some(material.proof),
        };
        let mut captured_logs = String::new();
        writeln!(captured_logs, "registration reply: {reply:?}").unwrap();
        writeln!(captured_logs, "registration refusal: {:?}", unavailable()).unwrap();
        assert_eq!(captured_logs.lines().count(), 2);
        assert!(captured_logs.contains("[REDACTED]"));
        assert!(!captured_logs.lines().any(|line| line.contains(&proof)));
        assert_eq!(serde_json::to_value(&reply).unwrap()["bind_proof"], proof);
        assert!(serde_json::to_value(&reply.scope)
            .unwrap()
            .get("bind_proof")
            .is_none());
    }

    #[test]
    fn bind_proof_needs_both_daemon_and_host_support() {
        for daemon in [false, true] {
            for host in [None, Some(BindProofSupport::V1)] {
                assert_eq!(
                    Capabilities {
                        bind_proof: daemon,
                        replace_if_idle: true
                    }
                    .protects(host),
                    daemon && host.is_some()
                );
            }
        }
    }

    #[test]
    fn published_scope_types_carry_only_the_verifier_in_records() {
        use subc_protocol::scope::{ScopeKind, ScopeRecord, ScopeSelector};
        let material = BindProofMaterial::mint().unwrap();
        let record = ScopeRecord::new("head", 2, ScopeKind::Head)
            .with_bind_proof_sha256(Some(material.sha256.clone()));
        let wire = serde_json::to_value(record).unwrap();
        let decoded: ScopeRecord = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(decoded.bind_proof_sha256, Some(material.sha256));
        assert!(wire.get("bind_proof").is_none());
        let selector = ScopeSelector::new(subc_protocol::Principal::Direct, "head", Some(2))
            .with_bind_proof(Some(material.proof.0.clone()));
        assert_eq!(
            serde_json::to_value(&selector).unwrap()["bind_proof"],
            material.proof.0
        );
        assert!(!format!("{selector:?}").contains(&material.proof.0));
        let refusal = epoch_in_use();
        assert_eq!(refusal.code, EPOCH_IN_USE);
        assert!(refusal.detail.is_none());
    }
}
