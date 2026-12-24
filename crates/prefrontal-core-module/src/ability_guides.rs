use prefrontal_core::held_memory::HeldBytes;
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use prefrontal_base::{
    catalog_blob::CatalogWire,
    catalog_consumer::CatalogConsumer,
    catalog_generation::{CatalogPin, PackageKind},
    catalog_install::InstalledPackages,
    knowhow::{tool_skills, Skill},
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::OnceCell;

use crate::manager_runtime::ManagerRuntime;

#[cfg(test)]
mod tests;

const TTL: Duration = Duration::from_secs(30);
const TIMEOUT: Duration = Duration::from_secs(3);
static GUIDES: LazyLock<GuideCache> = LazyLock::new(|| {
    prefrontal_core::held_memory::register(|report| GUIDES.held_memory(report));
    GuideCache::default()
});

type Skills = Arc<[Skill]>;

#[derive(Default)]
struct GuideCache(Mutex<BTreeMap<String, (Instant, Arc<OnceCell<Skills>>)>>);

impl GuideCache {
    fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("knowhow.ability_guides", &self.0, |guides, meter| {
            let skills = guides.values().filter_map(|(_, cell)| cell.get());
            let text: usize = skills.map(|skills| skills.held_bytes(meter)).sum();
            (guides.len(), text)
        });
    }
}

impl GuideCache {
    async fn get(&self, agent: &str, load: impl Future<Output = Skills>) -> Skills {
        let cached = {
            let mut entries = self.0.lock().unwrap();
            let now = Instant::now();
            entries.retain(|_, (expires, _)| *expires > now);
            Arc::clone(
                &entries
                    .entry(agent.to_owned())
                    .or_insert_with(|| (now + TTL, Arc::new(OnceCell::new())))
                    .1,
            )
        };
        let skills = cached.get_or_init(|| load).await;
        if self
            .0
            .lock()
            .unwrap()
            .get(agent)
            .is_some_and(|(_, current)| Arc::ptr_eq(current, &cached))
        {
            skills.clone()
        } else {
            // A grant can change while a guide read is in flight.
            Skills::default()
        }
    }

    fn invalidate(&self, agent: &str) {
        self.0.lock().unwrap().remove(agent);
    }
}

pub(crate) fn invalidate(agent: &str) {
    GUIDES.invalidate(agent);
}

/// Load guides for an explicit `knowhow` search or get, not while composing a head plan or prompt.
pub async fn skills(
    manager: &ManagerRuntime,
    agent: &str,
    catalog: Option<&CatalogConsumer>,
    installed: &InstalledPackages,
) -> Skills {
    GUIDES
        .get(agent, async {
            match fetch_rows(manager, agent).await {
                Ok(bytes) => match decode::<GuideRows>(&bytes) {
                    Ok(rows) => {
                        guide_skills(rows, installed.pins(), catalog.map(|c| &*c.wire)).await
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not decode Cerebellum's ability guides");
                        Skills::default()
                    }
                },
                Err(error) => {
                    tracing::debug!(%error, "could not read Cerebellum's ability guides");
                    Skills::default()
                }
            }
        })
        .await
}

fn guide_request(agent: &str) -> Value {
    json!({"method": "ability_access.guides", "params": {"agent_id": agent}})
}

async fn fetch_rows(manager: &ManagerRuntime, agent: &str) -> Result<Vec<u8>, String> {
    tokio::time::timeout(TIMEOUT, async {
        let consumer = crate::catalog_follower::shared_daemon_catalog_consumer(
            manager.connection_file(),
            &manager.catalog_consumer(),
        )
        .await
        .map_err(|error| error.message)?;
        prefrontal_base::route_open::call(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: "cerebellum".into(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "ability-guides"),
            guide_request(agent).to_string().into_bytes(),
            CallOptions {
                timeout: TIMEOUT,
                ..Default::default()
            },
        )
        .await
        .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| error.to_string())?
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    #[derive(Deserialize)]
    struct Envelope<T> {
        result: T,
    }
    serde_json::from_slice::<Envelope<T>>(bytes).map(|reply| reply.result)
}

#[derive(Deserialize)]
struct GuideRows {
    guides: Vec<GuideRow>,
}

#[derive(Deserialize)]
struct GuideRow {
    ability: String,
    title: String,
    version: String,
    namespace: Option<String>,
    guide: Guide,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Guide {
    BuiltIn { text: String },
    Installed { path: String, sha256: String },
}

async fn guide_skills<'a>(
    rows: GuideRows,
    pins: impl Iterator<Item = &'a CatalogPin>,
    wire: Option<&dyn CatalogWire>,
) -> Skills {
    let pins: BTreeMap<_, _> = pins
        .filter(|pin| pin.kind == PackageKind::Ability)
        .map(|pin| {
            (
                (pin.name.as_str(), pin.version.as_str()),
                &pin.archive_sha256,
            )
        })
        .collect();
    let mut skills = Vec::new();
    for row in rows.guides {
        let Some(id) = guide_id(&row.ability) else {
            continue;
        };
        let body = match row.guide {
            Guide::BuiltIn { text } => text,
            Guide::Installed { path, sha256 } => {
                let Some((wire, archive)) =
                    wire.zip(pins.get(&(row.ability.as_str(), row.version.as_str())))
                else {
                    continue;
                };
                let Some(text) = installed_text(wire, archive, &path, &sha256, &row.ability).await
                else {
                    continue;
                };
                text
            }
        };
        let oneliner = row.namespace.as_ref().map_or_else(
            || "How to call this ability from a code program; it has no short name yet.".into(),
            |namespace| format!("How to call tools.{namespace} from a code program."),
        );
        skills.push(Skill {
            id,
            name: None,
            title: row.title,
            oneliner,
            keywords: std::iter::once(row.ability).chain(row.namespace).collect(),
            body,
            source: tool_skills::SOURCE.into(),
            root: Default::default(),
        });
    }
    skills.into()
}

fn guide_id(package: &str) -> Option<String> {
    let tag = cortexkit_role_tool_provider::ability_capability_tag(package, 1)?;
    Some(format!(
        "ability.{}",
        tag.strip_prefix("ability:")?.strip_suffix("/v1")?
    ))
}

async fn installed_text(
    wire: &dyn CatalogWire,
    archive: &str,
    path: &str,
    expected: &str,
    ability: &str,
) -> Option<String> {
    #[derive(Deserialize)]
    struct Member {
        bytes: String,
        offset: usize,
        total: usize,
    }
    let reply = match wire
        .call(
            "catalog.read_member",
            json!({"archive_sha256": archive, "path": path}),
        )
        .await
    {
        Ok(reply) => reply,
        Err(error) => {
            tracing::debug!(ability, path, code = %error.code, "could not read an installed ability guide");
            return None;
        }
    };
    let member = decode::<Member>(&reply).ok()?;
    let bytes = STANDARD.decode(member.bytes).ok()?;
    // Ability guides fit in one catalog member chunk. Never index a partial reply.
    if member.offset != 0 || bytes.len() != member.total {
        return None;
    }
    let actual = prefrontal_base::catalog_blob::digest(&bytes);
    if actual != expected {
        tracing::warn!(
            ability,
            path,
            expected,
            actual,
            "installed ability guide digest mismatch"
        );
        return None;
    }
    String::from_utf8(bytes).ok()
}
