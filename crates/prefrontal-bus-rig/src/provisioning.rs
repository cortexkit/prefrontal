use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;

use async_nats::jetstream::consumer::{pull, AckPolicy};
use async_nats::jetstream::stream;
use bytes::Bytes;
use cortexkit_bus_naming::{
    bus_permissions, participant_permissions, shipped_streams, validate_consumer, validate_streams,
    validate_token, AccountNames, ConsumerSpec, DiscardPolicy as DeclaredDiscardPolicy,
    NamingError, StreamKind, TokenKind,
};
use serde::{Deserialize, Serialize};

use crate::constants::{
    CENSUS_HISTORY, CENSUS_TTL, DURABLE_ACK_WAIT, EFFECT_MAX_DELIVERIES, UNLIMITED_MAX_DELIVERIES,
};
use crate::report::FProvEvidence;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CredentialKind {
    BusModule,
    Process,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintedCredential {
    pub kind: CredentialKind,
    pub module_id: String,
    pub record_name: String,
    pub credential_public: String,
    pub user_jwt_id: String,
    pub generation: u64,
    pub epoch: u64,
    pub bound_agents: Vec<String>,
    pub bound_rooms: Vec<String>,
    pub schema_versions: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CensusValue {
    pub credential_public: String,
    pub user_jwt_id: String,
    pub spawn_generation: u64,
    pub credential_epoch: u64,
    pub schema_versions: BTreeMap<String, u64>,
    pub identities: Vec<String>,
    pub rooms: Vec<String>,
}

impl From<&MintedCredential> for CensusValue {
    fn from(credential: &MintedCredential) -> Self {
        Self {
            credential_public: credential.credential_public.clone(),
            user_jwt_id: credential.user_jwt_id.clone(),
            spawn_generation: credential.generation,
            credential_epoch: credential.epoch,
            schema_versions: credential.schema_versions.clone(),
            identities: credential.bound_agents.clone(),
            rooms: credential.bound_rooms.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableConsumer {
    pub durable: String,
    pub stream: String,
    pub filter_subjects: Vec<String>,
    pub ack_wait: std::time::Duration,
    pub max_deliver: i64,
}

#[derive(Debug, Clone)]
pub struct FProvPlan {
    pub account: AccountNames,
    pub credentials: Vec<MintedCredential>,
    pub consumers: Vec<DurableConsumer>,
}

impl FProvPlan {
    pub fn golden_fixture() -> Result<Self, ProvisionError> {
        let account = AccountNames::derive("box_goldenfixture")
            .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
        let bus = credential(
            CredentialKind::BusModule,
            "ckbus",
            "ckbus",
            "jwt_ckbus",
            1,
            0,
            &[],
            &[],
        )?;
        let participant_a = credential(
            CredentialKind::Process,
            "module_gold_a",
            "participant_gold_a",
            "jwt_agent_gold_a",
            7,
            0,
            &["agent_gold_a"],
            &["room_gold_bound"],
        )?;
        let participant_b = credential(
            CredentialKind::Process,
            "module_gold_b",
            "participant_gold_b",
            "jwt_agent_gold_b",
            11,
            0,
            &["agent_gold_b"],
            &["room_gold_bound"],
        )?;
        Self::new(account, vec![bus, participant_a, participant_b])
    }

    pub fn new(
        account: AccountNames,
        credentials: Vec<MintedCredential>,
    ) -> Result<Self, ProvisionError> {
        let consumers = declared_consumers(&account, &credentials)?;
        let plan = Self {
            account,
            credentials,
            consumers,
        };
        plan.validate()?;
        Ok(plan)
    }

    pub fn remint_membership(
        &self,
        module_id: &str,
        credential_public: &str,
        bound_rooms: &[&str],
    ) -> Result<Self, ProvisionError> {
        let mut credentials = self.credentials.clone();
        let credential = credentials
            .iter_mut()
            .find(|credential| credential.module_id == module_id)
            .ok_or_else(|| {
                ProvisionError::Invalid(format!(
                    "membership re-mint names unknown module {module_id}"
                ))
            })?;
        if credential.kind != CredentialKind::Process {
            return Err(ProvisionError::Invalid(
                "the bus-module credential has no room membership".into(),
            ));
        }
        credential.epoch += 1;
        credential.record_name = fixture_record_name(
            &credential.module_id,
            credential.generation,
            credential.epoch,
        )
        .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
        credential.credential_public = credential_public.to_owned();
        credential.bound_rooms = bound_rooms.iter().map(|room| (*room).to_owned()).collect();
        Self::new(self.account.clone(), credentials)
    }

    pub fn validate(&self) -> Result<(), ProvisionError> {
        let streams = shipped_streams(&self.account);
        validate_streams(&streams).map_err(|error| ProvisionError::Invalid(error.to_string()))?;
        let bus_count = self
            .credentials
            .iter()
            .filter(|credential| credential.kind == CredentialKind::BusModule)
            .count();
        if bus_count != 1 {
            return Err(ProvisionError::Invalid(format!(
                "F-PROV requires exactly one bus-module-shaped credential, observed {bus_count}"
            )));
        }
        let mut modules = BTreeSet::new();
        let mut records = BTreeSet::new();
        for credential in &self.credentials {
            if !modules.insert(&credential.module_id) {
                return Err(ProvisionError::Invalid(format!(
                    "duplicate census key {}",
                    credential.module_id
                )));
            }
            if !records.insert(&credential.record_name) {
                return Err(ProvisionError::Invalid(format!(
                    "duplicate credential record {}",
                    credential.record_name
                )));
            }
            let expected = fixture_record_name(
                &credential.module_id,
                credential.generation,
                credential.epoch,
            )
            .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
            if credential.record_name != expected {
                return Err(ProvisionError::Invalid(format!(
                    "credential {} is not shaped as {expected}",
                    credential.record_name
                )));
            }
            let rooms = credential
                .bound_rooms
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            match credential.kind {
                CredentialKind::BusModule => {
                    bus_permissions(&self.account, &credential.credential_public)
                }
                CredentialKind::Process => participant_permissions(
                    &self.account,
                    &credential.credential_public,
                    &credential.module_id,
                    &rooms,
                ),
            }
            .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
        }
        for consumer in &self.consumers {
            if consumer.ack_wait != DURABLE_ACK_WAIT {
                return Err(ProvisionError::Invalid(format!(
                    "consumer {} ack wait differs from 30 s",
                    consumer.durable
                )));
            }
            let stream = streams
                .iter()
                .find(|stream| stream.name == consumer.stream)
                .ok_or_else(|| {
                    ProvisionError::Invalid(format!(
                        "consumer {} names unknown stream {}",
                        consumer.durable, consumer.stream
                    ))
                })?;
            let expected_max = if stream.kind == StreamKind::Effect {
                EFFECT_MAX_DELIVERIES
            } else {
                UNLIMITED_MAX_DELIVERIES
            };
            if consumer.max_deliver != expected_max {
                return Err(ProvisionError::Invalid(format!(
                    "consumer {} max-deliver differs from {expected_max}",
                    consumer.durable
                )));
            }
            validate_consumer(
                &ConsumerSpec {
                    durable: consumer.durable.clone(),
                    stream: consumer.stream.clone(),
                    filter_subjects: consumer.filter_subjects.clone(),
                },
                &streams,
            )
            .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
        }
        Ok(())
    }

    pub async fn stand_up(
        &self,
        client: &async_nats::Client,
    ) -> Result<ProvisionedFProv, ProvisionError> {
        self.validate()?;
        let jetstream = async_nats::jetstream::new(client.clone());
        let declared_streams = shipped_streams(&self.account);
        for declared in &declared_streams {
            let retention = if declared.work_queue {
                stream::RetentionPolicy::WorkQueue
            } else {
                stream::RetentionPolicy::Limits
            };
            let discard = match declared.discard {
                DeclaredDiscardPolicy::Old => stream::DiscardPolicy::Old,
                DeclaredDiscardPolicy::New => stream::DiscardPolicy::New,
            };
            jetstream
                .create_stream(stream::Config {
                    name: declared.name.clone(),
                    subjects: declared.subjects.clone(),
                    retention,
                    max_age: declared.max_age,
                    max_bytes: declared.max_bytes as i64,
                    max_messages_per_subject: declared.max_msgs_per_subject.unwrap_or(-1),
                    discard,
                    storage: stream::StorageType::File,
                    ..Default::default()
                })
                .await
                .map_err(|error| {
                    ProvisionError::Nats(format!("create stream {}: {error}", declared.name))
                })?;
        }
        jetstream
            .create_stream(stream::Config {
                name: self.account.buckets().census_stream.clone(),
                subjects: vec![format!("$KV.{}.>", self.account.buckets().census)],
                max_messages_per_subject: CENSUS_HISTORY,
                max_age: CENSUS_TTL,
                discard: stream::DiscardPolicy::New,
                storage: stream::StorageType::File,
                allow_direct: true,
                allow_rollup: true,
                deny_delete: true,
                ..Default::default()
            })
            .await
            .map_err(|error| ProvisionError::Nats(format!("create census bucket: {error}")))?;
        let bucket = jetstream
            .get_key_value(self.account.buckets().census.clone())
            .await
            .map_err(|error| ProvisionError::Nats(format!("bind census bucket: {error}")))?;

        for consumer in &self.consumers {
            let stream = jetstream
                .get_stream(&consumer.stream)
                .await
                .map_err(|error| {
                    ProvisionError::Nats(format!("get stream {}: {error}", consumer.stream))
                })?;
            stream
                .create_consumer(pull::Config {
                    durable_name: Some(consumer.durable.clone()),
                    ack_policy: AckPolicy::Explicit,
                    ack_wait: consumer.ack_wait,
                    max_deliver: consumer.max_deliver,
                    filter_subjects: consumer.filter_subjects.clone(),
                    ..Default::default()
                })
                .await
                .map_err(|error| {
                    ProvisionError::Nats(format!(
                        "create consumer {} on {}: {error}",
                        consumer.durable, consumer.stream
                    ))
                })?;
        }

        let mut census_keys = BTreeSet::new();
        for credential in &self.credentials {
            let value = serde_json::to_vec(&CensusValue::from(credential))
                .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
            bucket
                .put(&credential.module_id, Bytes::from(value))
                .await
                .map_err(|error| {
                    ProvisionError::Nats(format!(
                        "write census key {}: {error}",
                        credential.module_id
                    ))
                })?;
            census_keys.insert(credential.module_id.clone());
        }

        Ok(ProvisionedFProv {
            evidence: FProvEvidence {
                account: self.account.account().to_owned(),
                stream_count: declared_streams.len(),
                census_bucket: self.account.buckets().census.clone(),
                durable_consumers: self.consumers.len(),
                declared_durable_consumers: self.consumers.len(),
                minted_credentials: self.credentials.len(),
                declared_credentials: self.credentials.len(),
                census_keys: census_keys.len(),
                census_written_before_first_publish: true,
            },
            minted_modules: self
                .credentials
                .iter()
                .map(|credential| credential.module_id.clone())
                .collect(),
            census_keys,
            first_publish_modules: BTreeSet::new(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct ProvisionedFProv {
    evidence: FProvEvidence,
    minted_modules: BTreeSet<String>,
    census_keys: BTreeSet<String>,
    first_publish_modules: BTreeSet<String>,
}

impl ProvisionedFProv {
    pub fn evidence(&self) -> &FProvEvidence {
        &self.evidence
    }

    pub fn permit_first_publish(&mut self, module_id: &str) -> Result<(), ProvisionError> {
        if !self.minted_modules.contains(module_id) {
            return Err(ProvisionError::FirstPublish(format!(
                "module {module_id} has no minted credential"
            )));
        }
        if !self.census_keys.contains(module_id) {
            return Err(ProvisionError::FirstPublish(format!(
                "module {module_id} has no census key"
            )));
        }
        self.first_publish_modules.insert(module_id.to_owned());
        Ok(())
    }

    pub fn withhold_census_key_for_control(&mut self, module_id: &str) {
        self.census_keys.remove(module_id);
    }
}

fn credential(
    kind: CredentialKind,
    module_id: &str,
    credential_public: &str,
    user_jwt_id: &str,
    generation: u64,
    epoch: u64,
    agents: &[&str],
    rooms: &[&str],
) -> Result<MintedCredential, ProvisionError> {
    let record_name = fixture_record_name(module_id, generation, epoch)
        .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
    Ok(MintedCredential {
        kind,
        module_id: module_id.to_owned(),
        record_name,
        credential_public: credential_public.to_owned(),
        user_jwt_id: user_jwt_id.to_owned(),
        generation,
        epoch,
        bound_agents: agents.iter().map(|value| (*value).to_owned()).collect(),
        bound_rooms: rooms.iter().map(|value| (*value).to_owned()).collect(),
        schema_versions: BTreeMap::from([("message-plane".to_owned(), 1)]),
    })
}

// Preserve the rig's fixture label after the vault stopped holding process
// records. This label is never used to read or write a vault record. Its bytes
// and validation match commons/crates/cortexkit-bus-naming/src/names.rs:254-261.
fn fixture_record_name(
    module_id: &str,
    generation: u64,
    epoch: u64,
) -> Result<String, NamingError> {
    validate_token(TokenKind::ModuleId, module_id)?;
    Ok(format!("nats.{module_id}.g{generation}.e{epoch}"))
}

fn declared_consumers(
    account: &AccountNames,
    credentials: &[MintedCredential],
) -> Result<Vec<DurableConsumer>, ProvisionError> {
    let mut consumers = Vec::new();
    for credential in credentials
        .iter()
        .filter(|credential| credential.kind == CredentialKind::Process)
    {
        for agent in &credential.bound_agents {
            let durable = AccountNames::consumer_name(agent)
                .map_err(|error| ProvisionError::Invalid(error.to_string()))?;
            consumers.push(DurableConsumer {
                durable: durable.clone(),
                stream: account.streams().room.clone(),
                filter_subjects: credential
                    .bound_rooms
                    .iter()
                    .map(|room| account.room_post(room))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| ProvisionError::Invalid(error.to_string()))?,
                ack_wait: DURABLE_ACK_WAIT,
                max_deliver: UNLIMITED_MAX_DELIVERIES,
            });
            consumers.push(DurableConsumer {
                durable: durable.clone(),
                stream: account.streams().wake.clone(),
                filter_subjects: vec![account
                    .wake_fire(agent)
                    .map_err(|error| ProvisionError::Invalid(error.to_string()))?],
                ack_wait: DURABLE_ACK_WAIT,
                max_deliver: UNLIMITED_MAX_DELIVERIES,
            });
            consumers.push(DurableConsumer {
                durable: durable.clone(),
                stream: account.streams().peer.clone(),
                filter_subjects: vec![account
                    .peer_filter(agent)
                    .map_err(|error| ProvisionError::Invalid(error.to_string()))?],
                ack_wait: DURABLE_ACK_WAIT,
                max_deliver: UNLIMITED_MAX_DELIVERIES,
            });
            consumers.push(DurableConsumer {
                durable,
                stream: account.streams().effect.clone(),
                filter_subjects: vec![account
                    .effect_filter(agent)
                    .map_err(|error| ProvisionError::Invalid(error.to_string()))?],
                ack_wait: DURABLE_ACK_WAIT,
                max_deliver: EFFECT_MAX_DELIVERIES,
            });
        }
    }
    consumers.push(DurableConsumer {
        durable: "c_ckbus_dead".to_owned(),
        stream: account.streams().effect_dead.clone(),
        filter_subjects: vec![account.effect_dead()],
        ack_wait: DURABLE_ACK_WAIT,
        max_deliver: UNLIMITED_MAX_DELIVERIES,
    });
    Ok(consumers)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProvisionError {
    Invalid(String),
    Nats(String),
    FirstPublish(String),
}

impl fmt::Display for ProvisionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => write!(f, "invalid F-PROV plan: {reason}"),
            Self::Nats(reason) => write!(f, "F-PROV NATS operation failed: {reason}"),
            Self::FirstPublish(reason) => write!(f, "F-PROV first-publish gate failed: {reason}"),
        }
    }
}

impl Error for ProvisionError {}

#[cfg(test)]
mod tests {
    use super::fixture_record_name;

    #[test]
    fn fixture_record_name_preserves_labels_and_module_token_validation() {
        assert_eq!(
            fixture_record_name("module_gold_a", 7, 1).unwrap(),
            "nats.module_gold_a.g7.e1"
        );
        assert_eq!(
            fixture_record_name("ckbus", 0, 0).unwrap(),
            "nats.ckbus.g0.e0"
        );
        for invalid in ["", "module.with.dot", "module*", "module>"] {
            assert!(fixture_record_name(invalid, 7, 1).is_err(), "{invalid:?}");
        }
    }
}
