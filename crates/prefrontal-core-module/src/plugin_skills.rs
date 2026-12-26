//! Request-local access to Service Connections' reviewed plugin skills.

use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

use crate::{catalog_follower::CatalogSlot, manager_runtime::ManagerRuntime, plugin_access};

const TIMEOUT: Duration = Duration::from_secs(3);
const MAX_FILE_BYTES: usize = 1024 * 1024;
const STALE: &str = "skill_inventory_stale";
const UNAVAILABLE: &str = "skill_source_unavailable";
const NOT_AVAILABLE: &str = "skill_not_available";
const UNVERIFIED: &str = "skill_file_unverified";
const UNSUPPORTED: &str = "skill_file_unsupported";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
enum SourceKind {
    PluginPackage,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Source {
    // Never read, but a listing with any other kind of source is refused.
    #[serde(rename = "kind")]
    _kind: SourceKind,
    pub(crate) package: String,
    pub(crate) plugin_title: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Skill {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) title: Option<String>,
    pub(crate) guide: bool,
    pub(crate) source: Source,
}

#[derive(Debug, Deserialize)]
pub(crate) struct UnavailableSource {
    #[serde(rename = "kind")]
    _kind: SourceKind,
    pub(crate) package: Option<String>,
    pub(crate) reason_code: String,
}

#[derive(Debug, Deserialize)]
struct Listing {
    revision: String,
    skills: Vec<Skill>,
    unavailable_sources: Vec<UnavailableSource>,
}

/// A successful empty listing has a revision. A failed listing has no
/// revision, no rows and only a source-wide unavailable hint.
#[derive(Debug)]
pub(crate) struct Snapshot {
    agent: String,
    generation: u64,
    pub(crate) revision: Option<String>,
    pub(crate) skills: Vec<Skill>,
    pub(crate) unavailable_sources: Vec<UnavailableSource>,
}

impl Snapshot {
    /// Check just before publishing: the inventory might have changed while
    /// the caller was ranking results or preparing a plan.
    pub(crate) fn ensure_current(&self) -> Result<(), ErrorBody> {
        if plugin_access::generation(&self.agent) != self.generation {
            return Err(refusal(STALE));
        }
        Ok(())
    }

    fn skill(&self, id: &str) -> Option<&Skill> {
        self.skills.iter().find(|row| row.id == id)
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct File {
    pub(crate) text: String,
    pub(crate) size: usize,
    pub(crate) digest: String,
    pub(crate) source: Source,
}

pub(crate) struct Client<'a> {
    connection_file: &'a Path,
    catalog_consumer: CatalogSlot,
}

impl ManagerRuntime {
    pub(crate) fn plugin_skills(&self) -> Client<'_> {
        Client {
            connection_file: self.connection_file(),
            catalog_consumer: self.catalog_consumer(),
        }
    }
}

#[derive(Serialize)]
struct ListParams<'a> {
    agent_id: &'a str,
}

#[derive(Serialize)]
struct ReadParams<'a> {
    agent_id: &'a str,
    id: &'a str,
    revision: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<&'a str>,
}

impl Client<'_> {
    /// Call once per consumer request. There is no shared listing cache.
    pub(crate) async fn list(&self, agent: &str) -> Snapshot {
        let generation = plugin_access::generation(agent);
        let listing = self
            .call::<Listing>("plugin_skills.list", ListParams { agent_id: agent })
            .await
            .and_then(validate_listing);
        let (revision, skills, unavailable_sources) = match listing {
            Ok(listing) => (
                Some(listing.revision),
                listing.skills,
                listing.unavailable_sources,
            ),
            Err(error) => {
                tracing::warn!(agent, code = %error.code, "Plugin skills listing unavailable");
                (
                    None,
                    Vec::new(),
                    vec![UnavailableSource {
                        _kind: SourceKind::PluginPackage,
                        package: None,
                        reason_code: "source_unavailable".into(),
                    }],
                )
            }
        };
        Snapshot {
            agent: agent.into(),
            generation,
            revision,
            skills,
            unavailable_sources,
        }
    }

    /// Read a producer ID the caller has resolved as visible and not Off in
    /// `snapshot`. If Plexus reports stale, the caller must resolve visibility
    /// and delivery again from the fresh snapshot, for that same ID only.
    pub(crate) async fn read_visible<Fut: Future<Output = bool>>(
        &self,
        snapshot: &Snapshot,
        id: &str,
        path: Option<&str>,
        visible_on_refresh: impl FnOnce(Snapshot) -> Fut,
    ) -> Result<File, ErrorBody> {
        snapshot.ensure_current()?;
        let first = self.read(snapshot, id, path).await;
        snapshot.ensure_current()?;
        let Err(stale) = first else {
            return first;
        };
        if stale.code != STALE {
            return Err(stale);
        }

        let fresh = self.list(&snapshot.agent).await;
        snapshot.ensure_current()?;
        let (Some(revision), Some(row)) = (&fresh.revision, fresh.skill(id)) else {
            return Err(stale);
        };
        if !snapshot
            .skill(id)
            .is_some_and(|prior| prior.source.package == row.source.package)
        {
            return Err(stale);
        }
        let revision = revision.clone();
        let package = row.source.package.clone();
        let visible = visible_on_refresh(fresh).await;
        snapshot.ensure_current()?;
        if !visible {
            return Err(stale);
        }
        let second = self
            .read_file(&snapshot.agent, id, &revision, path, &package)
            .await;
        snapshot.ensure_current()?;
        second
    }

    async fn read(
        &self,
        snapshot: &Snapshot,
        id: &str,
        path: Option<&str>,
    ) -> Result<File, ErrorBody> {
        let revision = snapshot
            .revision
            .as_deref()
            .ok_or_else(|| refusal(UNAVAILABLE))?;
        let row = snapshot.skill(id).ok_or_else(|| refusal(NOT_AVAILABLE))?;
        self.read_file(&snapshot.agent, id, revision, path, &row.source.package)
            .await
    }

    async fn read_file(
        &self,
        agent: &str,
        id: &str,
        revision: &str,
        path: Option<&str>,
        package: &str,
    ) -> Result<File, ErrorBody> {
        let file = self
            .call::<File>(
                "plugin_skills.read",
                ReadParams {
                    agent_id: agent,
                    id,
                    revision,
                    path,
                },
            )
            .await?;
        check_file(file, package)
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: impl Serialize,
    ) -> Result<T, ErrorBody> {
        #[derive(Serialize)]
        struct Request<'a, P> {
            method: &'a str,
            params: P,
        }
        let request = Request { method, params };
        #[cfg(any(test, feature = "test-support"))]
        if let Some(reply) = crate::agent_configuration::test_support::plugin_reply(
            &serde_json::to_value(&request).map_err(|_| refusal(UNAVAILABLE))?,
        ) {
            return decode(&reply.map_err(|_| refusal(UNAVAILABLE))?);
        }
        let request = serde_json::to_vec(&request).map_err(|_| refusal(UNAVAILABLE))?;
        let reply = tokio::time::timeout(TIMEOUT, async {
            let consumer = crate::catalog_follower::shared_daemon_catalog_consumer(
                self.connection_file,
                &self.catalog_consumer,
            )
            .await
            .map_err(|_| refusal(UNAVAILABLE))?;
            prefrontal_base::route_open::call(
                &consumer,
                RouteTarget::ManagementSurface {
                    module_id: plugin_access::MODULE.into(),
                },
                BindIdentity::new(prefrontal_core::MODULE_ID, "plugin-access"),
                request,
                CallOptions {
                    timeout: TIMEOUT,
                    ..Default::default()
                },
            )
            .await
            .map_err(call_refusal)
        })
        .await
        .map_err(|_| refusal(UNAVAILABLE))??;
        decode(&reply)
    }
}

fn validate_listing(listing: Listing) -> Result<Listing, ErrorBody> {
    let mut ids = BTreeSet::new();
    if listing.revision.trim().is_empty()
        || listing.skills.iter().any(|row| {
            row.id.trim().is_empty() || row.source.package.trim().is_empty() || !ids.insert(&row.id)
        })
        || listing.unavailable_sources.iter().any(|source| {
            source
                .package
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
                || source.reason_code.trim().is_empty()
        })
    {
        return Err(refusal(UNAVAILABLE));
    }
    Ok(listing)
}

fn check_file(file: File, package: &str) -> Result<File, ErrorBody> {
    let bytes = file.text.as_bytes();
    if bytes.len() > MAX_FILE_BYTES || file.size > MAX_FILE_BYTES {
        return Err(refusal(UNSUPPORTED));
    }
    if file.source.package != package
        || file.size != bytes.len()
        || file.digest != format!("{:x}", Sha256::digest(bytes))
    {
        return Err(refusal(UNVERIFIED));
    }
    Ok(file)
}

fn call_refusal(error: CallError) -> ErrorBody {
    match error {
        CallError::Module(body) => body,
        _ => refusal(UNAVAILABLE),
    }
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ErrorBody> {
    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Reply<T> {
        Result(T),
        Error(ErrorBody),
    }
    match serde_json::from_slice(bytes).map_err(|_| refusal(UNAVAILABLE))? {
        Reply::Result(result) => Ok(result),
        Reply::Error(error) => Err(error),
    }
}

/// The refusals this module raises itself. Service Connections' own refusals
/// keep the message they arrived with.
fn refusal(code: &str) -> ErrorBody {
    let message = match code {
        STALE => "The plugin skills changed during this read. Look the skill up again, then retry.",
        NOT_AVAILABLE => "This plugin skill isn't available to this Fonso.",
        UNVERIFIED => {
            "The file doesn't match the installed plugin package, so its text wasn't used."
        }
        UNSUPPORTED => "The file is over the 1 MiB limit for a plugin skill file.",
        _ => "Service Connections can't provide plugin skills right now. Retry shortly.",
    };
    ErrorBody::new(code, message)
}

/// Apply only after the event reader verifies Plexus as the sender. The
/// revision is a hint, not an authorized listing or an inbox event. Returns
/// the agent whose skills changed.
pub(crate) fn invalidate(body: &[u8]) -> Result<String, crate::bus::event_readers::ReadFailure> {
    use crate::bus::event_readers::ReadFailure;

    #[derive(Deserialize)]
    struct Changed {
        agent_id: String,
        revision: String,
    }
    let event: Changed = serde_json::from_slice(body).map_err(|_| ReadFailure::Permanent)?;
    crate::bus::tokens::validate_agent(&event.agent_id).map_err(|_| ReadFailure::Permanent)?;
    if event.revision.trim().is_empty() {
        return Err(ReadFailure::Permanent);
    }
    plugin_access::mark_changed(&event.agent_id);
    Ok(event.agent_id)
}

#[cfg(test)]
mod tests;
