use super::{BasalCoreClient, BasalCoreError, InstantiateParams, InstantiateReply};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Deserialize)]
pub struct PackageSupersedeReply {
    pub package: String,
    pub by: String,
}

impl BasalCoreError {
    pub(crate) fn moved_template(&self) -> Option<&str> {
        let Self::Refused(error) = self else {
            return None;
        };
        if error.code != "template_moved" {
            return None;
        }
        error
            .detail
            .as_ref()?
            .get("use")?
            .as_str()
            .filter(|package| !package.is_empty())
    }
}

impl BasalCoreClient {
    pub(super) async fn instantiate_following_move(
        &self,
        params: &InstantiateParams,
    ) -> Result<(InstantiateReply, bool), BasalCoreError> {
        match self.call("flow.instantiate", params).await {
            Ok(reply) => Ok((reply, false)),
            Err(error) => {
                let Some(template) = error.moved_template().filter(|by| *by != params.template)
                else {
                    return Err(error);
                };
                let reply = self.instantiate_catalog_template(params, template).await?;
                if reply.template != template {
                    return Err(BasalCoreError::UnreadableReply {
                        method: "flow.instantiate",
                        detail:
                            "Basal answered for a different catalog template than the one started"
                                .into(),
                    });
                }
                Ok((reply, true))
            }
        }
    }

    pub(crate) async fn package_supersede(
        &self,
        package: &str,
        by: &str,
    ) -> Result<PackageSupersedeReply, BasalCoreError> {
        #[derive(Serialize)]
        struct Request<'a> {
            package: &'a str,
            by: &'a str,
        }
        self.call("package.supersede", &Request { package, by })
            .await
    }

    pub(crate) async fn instantiate_catalog_template(
        &self,
        params: &InstantiateParams,
        template: &str,
    ) -> Result<InstantiateReply, BasalCoreError> {
        #[derive(Serialize)]
        struct Request<'a> {
            template: &'a str,
            params: &'a BTreeMap<String, Value>,
            expires_in: &'a str,
            agent_id: &'a str,
        }
        self.call(
            "flow.instantiate",
            &Request {
                template,
                params: &params.params,
                expires_in: &params.expires_in,
                agent_id: &params.agent_id,
            },
        )
        .await
    }
}
