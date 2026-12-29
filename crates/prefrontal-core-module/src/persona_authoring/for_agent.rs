//! `persona.save_for_agent`: save a private persona and give it to one Fonso.

use std::future::Future;

use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::persona::catalog::loader::head_persona_package;
use prefrontal_base::persona::private;
use prefrontal_core_store::agent_configuration::AgentConfigurationError;
use prefrontal_core_store::local_persona::{
    AuthoringRefusal, RequestReceipt, SaveForAgent, SAVE_FOR_AGENT,
};
use prefrontal_core_store::CoreStoreError;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{authoring_error, invalid, layer, request_digest, store_error, string};
use crate::agent_configuration::{private_offer, refuse_held_elsewhere, write_refusal};
use crate::manager_runtime::ManagerRuntime;
use crate::runner_head_refresh::{head_lock, Policy, RefreshOutcome};
use crate::runner_head_runtime::{default_apply, outgoing_flows, refresh_policy};

#[cfg(test)]
mod tests;

/// One request, by the key under which its reply is recorded.
struct Request<'a> {
    key: &'a str,
    digest: String,
    agent_id: &'a str,
    policy: Option<Policy>,
}

impl ManagerRuntime {
    pub async fn save_persona_for_agent(&self, params: Value) -> Result<Value, ErrorBody> {
        self.save_persona_for_agent_using(params, |agent_id, policy| async move {
            self.refresh_runner_head(&agent_id, policy, true, false)
                .await
        })
        .await
    }

    pub async fn save_persona_for_agent_using<F>(
        &self,
        params: Value,
        refresh: impl FnMut(String, Option<Policy>) -> F,
    ) -> Result<Value, ErrorBody>
    where
        F: Future<Output = Result<RefreshOutcome, ErrorBody>>,
    {
        let request = Request {
            key: string(&params, "request_key")?,
            digest: request_digest(&params),
            agent_id: string(&params, "agent_id")?,
            policy: refresh_policy(params.get("apply").unwrap_or(&default_apply()))?,
        };
        let _guard = head_lock(request.agent_id).await;
        // A repeat gets its reply also when the Fonso couldn't take the persona any more.
        let receipt = self
            .store
            .private_persona_request_status(SAVE_FOR_AGENT, request.key, &request.digest)
            .map_err(store_error)?;
        let reply = match receipt {
            RequestReceipt::Recorded(reply) => reply,
            RequestReceipt::Conflict => {
                return Err(authoring_error(AuthoringRefusal::RequestKeyConflict))
            }
            RequestReceipt::NotRecorded => self.store_persona_for_agent(&request, &params)?,
        };
        Ok(self.give_chat_its_persona(&request, reply, refresh).await)
    }

    fn store_persona_for_agent(
        &self,
        request: &Request<'_>,
        params: &Value,
    ) -> Result<Value, ErrorBody> {
        refuse_held_elsewhere(&self.store, request.agent_id)?;
        let mut content = params.clone();
        let members = content.as_object_mut().ok_or_else(|| invalid("params"))?;
        members.remove("agent_id");
        members.remove("apply");
        let intent = layer::parse_intent(&content);

        let (_, projection_version) = self.store.catalog_projection_version();
        let installed = self.installed_packages();
        let cache = BlobCache::for_database(&self.core_ctx.sqlite_path);
        // Read before the configuration: if that changes in between, the save is refused.
        let expected = self
            .store
            .catalog_plan_inputs(request.agent_id)
            .map_err(store_error)?;
        let configuration = self
            .store
            .agent_configuration(request.agent_id)
            .map_err(store_error)?
            .filter(|row| !row.autonomy_only);
        let current = head_persona_package(
            configuration
                .as_ref()
                .map(|row| row.persona_id.as_str())
                .or(expected.persona_ref.as_deref()),
        );
        let copied = intent.as_ref().ok().and_then(layer::Input::source_package);
        let target = SaveForAgent {
            agent_id: request.agent_id,
            expected: &expected,
            fallback_persona: head_persona_package(expected.persona_ref.as_deref()),
            outgoing_flows: &outgoing_flows(&installed, &expected, configuration.as_ref()),
            projection_version,
            copies_current_catalog: expected.local_digest.is_none() && copied == Some(current),
        };
        self.store
            .save_private_persona_for_agent(
                request.key,
                &request.digest,
                intent
                    .as_ref()
                    .map(layer::Input::intent)
                    .map_err(Clone::clone),
                |source| {
                    intent
                        .as_ref()
                        .map_err(Clone::clone)?
                        .save(source, &installed, &cache)
                },
                &target,
                |bytes, copied| {
                    let package = bytes.checked_package().ok_or_else(|| invalid("body"))?;
                    private::verify_dependencies(&package, &installed)?;
                    private_offer(&package, copied)
                },
            )
            .map_err(moving_or_store_error)?
            .map_err(authoring_error)
    }

    /// Give the chat the plan with the saved persona, if it still waits for one.
    /// The persona is stored by now, so a chat that can't take it is no error:
    /// the reply says so, and the plan stays due like after any stored change.
    async fn give_chat_its_persona<F>(
        &self,
        request: &Request<'_>,
        recorded: Value,
        refresh: impl FnMut(String, Option<Policy>) -> F,
    ) -> Value
    where
        F: Future<Output = Result<RefreshOutcome, ErrorBody>>,
    {
        if request.policy.is_none() || recorded["agent"]["plan_sent"] == true {
            return recorded;
        }
        let sent = match self.store.catalog_plan_inputs(request.agent_id) {
            // The Fonso got another persona since. Its plan isn't this request's.
            Ok(inputs) if inputs.local_digest.as_deref() != recorded["digest"].as_str() => {
                return recorded;
            }
            Ok(_) => {
                self.send_stored_persona(request.agent_id, request.policy, false, refresh)
                    .await
            }
            Err(error) => Err(store_error(error)),
        };
        let mut reply = recorded.clone();
        match sent {
            Ok(sent) => {
                reply["agent"]["plan_sent"] = json!(sent);
                if let Some(reply) = reply.as_object_mut() {
                    reply.remove("chat");
                }
            }
            Err(error) => reply["chat"] = json!({"code": error.code}),
        }
        if reply != recorded {
            if let Err(error) =
                self.store
                    .record_private_persona_plan(request.key, &request.digest, &reply)
            {
                tracing::warn!(%error, "could not record whether the chat got its saved persona");
            }
        }
        reply
    }
}

fn moving_or_store_error(error: CoreStoreError) -> ErrorBody {
    if error.refusal().is_some() {
        write_refusal(AgentConfigurationError::Store(error))
    } else {
        store_error(error)
    }
}
