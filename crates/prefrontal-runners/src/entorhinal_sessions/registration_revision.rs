use super::{register_head_once, register_with_expectation, Registration, SessionService};
use prefrontal_core_store::{entorhinal_head_registration::HeadRegistration, AlfonsoCoreStore};
use serde::Deserialize;
use subc_protocol::ErrorBody;

#[derive(Debug, Deserialize)]
struct Current {
    #[serde(rename = "ref")]
    session_ref: String,
    ref_kind: String,
    registration_revision: i64,
    ended_at_ms: Option<i64>,
    harness: Option<String>,
    session: Option<String>,
}

impl Current {
    fn competes_with(&self, request: &Registration) -> bool {
        (self.ref_kind != request.ref_kind || self.session_ref != request.session_ref)
            && self.ended_at_ms.is_none()
            && (self.harness.is_some() || self.session.is_some())
    }
}

fn read_current(error: &ErrorBody) -> Option<Option<Current>> {
    if error.code != "registration_changed" {
        return None;
    }
    let current = error.detail.as_ref()?.get("current")?;
    serde_json::from_value(current.clone()).ok()
}

#[derive(Clone, Copy)]
pub(crate) enum Writer {
    Ordinary,
    AdoptedSwitch,
    Import,
}

pub(crate) enum Write {
    Accepted(Option<i64>),
    Checking(ErrorBody),
}

pub(crate) enum Expectation {
    Legacy,
    Compare(Option<i64>),
}

fn store_error(error: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}

async fn register_once(
    service: &dyn SessionService,
    request: &Registration,
    expected: Option<i64>,
    writer: Writer,
) -> Result<Option<i64>, ErrorBody> {
    match writer {
        Writer::Import => register_with_expectation(service, request, expected).await,
        _ => register_head_once(service, request, expected).await,
    }
}

pub(crate) async fn expectation(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    agent: &str,
) -> Result<Expectation, ErrorBody> {
    if service.registration_revision_advertised().await {
        store
            .entorhinal_registration_revision(agent)
            .map(Expectation::Compare)
            .map_err(store_error)
    } else {
        Ok(Expectation::Legacy)
    }
}

pub(crate) async fn write(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    request: &Registration,
    head: &HeadRegistration,
    now: i64,
    expectation: Expectation,
    writer: Writer,
) -> Result<Write, ErrorBody> {
    let previous = match expectation {
        Expectation::Compare(previous) if !request.delegated => previous,
        _ => {
            return register_once(service, request, None, writer)
                .await
                .map(Write::Accepted)
        }
    };
    let result = register_once(service, request, Some(previous.unwrap_or(0)), writer).await;
    let error = match result {
        Ok(revision) => return Ok(Write::Accepted(revision)),
        Err(error) => error,
    };
    let Some(current) = read_current(&error) else {
        return Err(error);
    };
    if let (Some(previous), Some(current)) = (previous, current.as_ref()) {
        if current.competes_with(request) {
            match writer {
                Writer::Ordinary | Writer::Import => {
                    store
                        .request_follow_newest_after_registration_change(
                            head,
                            previous,
                            current.registration_revision,
                            now,
                        )
                        .map_err(store_error)?;
                    return Ok(Write::Checking(error));
                }
                Writer::AdoptedSwitch => {
                    // The switch has already adopted its destination. Its source cannot resume.
                    tracing::warn!(agent_id = %head.agent_id,
                        current_harness = ?current.harness, current_session = ?current.session,
                        current_revision = current.registration_revision,
                        destination_harness = %head.harness, destination_session = %head.native_session,
                        "An adopted harness switch will replace a different open registration");
                }
            }
        }
    }
    // The second registration can also lose to a concurrent writer. Leave that refusal for a future pass.
    let observed = current.map_or(0, |row| row.registration_revision);
    register_once(service, request, Some(observed), writer)
        .await
        .map(Write::Accepted)
}

#[cfg(test)]
pub(crate) const HEAD_RECORDING: &str = include_str!(
    "../../../../test-vectors/ento-registration-revision-v1/registration-revision-heads.json"
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        entorhinal_session_sync::newest_registered_local_head,
        entorhinal_sessions::{read_registration, register_with_expectation},
    };
    use serde_json::{json, Value};

    struct Reply(Vec<u8>);

    #[async_trait::async_trait]
    impl SessionService for Reply {
        async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, ErrorBody> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn served_registration_revision_recording_reaches_the_decoders() {
        let recording: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../test-vectors/ento-registration-revision-v1/registration-revision.json"
        ))
        .unwrap();
        let refusal = |index: usize| {
            serde_json::from_value::<ErrorBody>(recording[index]["reply"].clone()).unwrap()
        };
        let ack = |index: usize| {
            read_registration(&serde_json::to_vec(&recording[index]["reply"]).unwrap()).unwrap()
        };
        assert!(matches!(read_current(&refusal(0)), Some(None)));
        assert_eq!(ack(1).registration_revision, Some(100));
        let page = Reply(serde_json::to_vec(&recording[2]["reply"]).unwrap());
        let agent = recording[2]["request"]["params"]["agent_id"]
            .as_str()
            .unwrap();
        assert!(newest_registered_local_head(&page, agent, "local")
            .await
            .unwrap()
            .is_none());
        assert_eq!(ack(3).registration_revision, Some(101));
        let current = read_current(&refusal(4)).unwrap().unwrap();
        assert_eq!(current.registration_revision, 101);
        assert_eq!(current.session.as_deref(), Some("newest-chat"));
    }

    #[test]
    fn served_head_registration_acknowledgements_keep_the_revision_across_refs() {
        let recording: Vec<Value> = serde_json::from_str(HEAD_RECORDING).unwrap();
        for (index, revision, session) in [
            (0, 100, "first-chat"),
            (1, 101, "second-chat"),
            (3, 102, "first-chat"),
        ] {
            let ack = read_registration(&serde_json::to_vec(&recording[index]["reply"]).unwrap())
                .unwrap();
            assert_eq!(ack.registration_revision, Some(revision));
            assert_eq!(ack.session_id, session);
        }
    }

    #[tokio::test]
    async fn a_compare_acknowledgement_without_a_revision_is_unreadable() {
        let request = Registration::head(
            "head",
            "opencode2",
            prefrontal_test_support::test_absolute_path!("/project"),
            "chat",
        );
        let service = Reply(serde_json::to_vec(&json!({"result":request.params()})).unwrap());
        assert!(register_with_expectation(&service, &request, None)
            .await
            .is_ok());
        let error = register_with_expectation(&service, &request, Some(0))
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_reply");
    }
}
