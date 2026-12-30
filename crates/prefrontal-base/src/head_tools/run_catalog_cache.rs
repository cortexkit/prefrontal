//! Provider answers to a program's `tool.catalog` read, kept between programs.
//!
//! The cache is no permission. A kept answer only says which tools a provider
//! listed a moment ago; on every call the provider itself decides, from the
//! identity the daemon attests, whether that call may run.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::{BoxFuture, FutureExt, Shared, WeakShared};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;
use tokio::time::Instant;

use super::Port;
use crate::fetch_plan::preflight::{is_digest_only_answer, presets_from_answer};
use crate::flow_relay::HeadScope;
use crate::forwarding_provider::{answer_program_scope_catalog, ServedTools};
pub(crate) use crate::run_catalog::CatalogAnswer;

/// An answer older than this is still used, and one background read replaces
/// it for the next program.
const REFRESH_AFTER: Duration = Duration::from_secs(5);
/// An answer this old is never used.
const KEEP: Duration = Duration::from_secs(30);
/// How long a program waits to learn whether a provider names removed tools.
const DESCRIBE_WAIT: Duration = Duration::from_secs(1);
/// The most answers kept at once: about nine providers for each of 56 agents
/// that ran a program within [`KEEP`]. Past it the oldest answer goes.
const MAX_ANSWERS: usize = 512;

type ReadResult = Result<Arc<CatalogAnswer>, ErrorBody>;
type SharedRead = Shared<BoxFuture<'static, ReadResult>>;
type EntryDigest = [u8; 32];

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    module: String,
    /// The module's whole entry in the daemon catalog this program read. A
    /// restart (`incarnation`, `spawn`), a readiness change and a new
    /// declaration each make another key.
    entry: EntryDigest,
    scope_ref: String,
    scope_epoch: u64,
    root: PathBuf,
    request: String,
}
prefrontal_core::held_bytes!(Key {
    module,
    scope_ref,
    root,
    request
});

struct Kept {
    agent: String,
    read_at: Instant,
    answer: Arc<CatalogAnswer>,
}
prefrontal_core::held_bytes!(Kept { agent, answer });

/// A read some program or a background refresh is waiting for. The readers
/// own it, so a read nobody waits for any more is cancelled.
struct Reading {
    agent: String,
    id: u64,
    read: WeakShared<BoxFuture<'static, ReadResult>>,
}

#[derive(Default)]
struct State {
    kept: HashMap<Key, Kept>,
    reading: HashMap<Key, Reading>,
    last_read: u64,
    /// Per module, whether the incarnation with this catalog entry advertises
    /// removal notices in its `role.describe`.
    catalog_roles: HashMap<String, (EntryDigest, CatalogRole)>,
    /// Core's own last answer for a program's scope, and the tools core served
    /// when it was made.
    own: Option<(ServedTools, Arc<CatalogAnswer>)>,
}
prefrontal_core::held_bytes!(entries(kept) State { kept, catalog_roles, own });

#[derive(Clone, Copy, Default)]
pub(super) struct CatalogRole {
    pub(super) removed: bool,
    pub(super) omit: bool,
}

prefrontal_core::held_bytes!(CatalogRole { removed, omit });

impl State {
    fn current_read(&self, key: &Key) -> Option<SharedRead> {
        self.reading.get(key)?.read.upgrade()
    }

    fn drop_expired(&mut self, now: Instant) {
        self.kept
            .retain(|_, kept| now.duration_since(kept.read_at) < KEEP);
    }

    fn keep(&mut self, key: Key, agent: String, read_at: Instant, answer: Arc<CatalogAnswer>) {
        self.drop_expired(Instant::now());
        if self.kept.len() >= MAX_ANSWERS && !self.kept.contains_key(&key) {
            let oldest = self
                .kept
                .iter()
                .min_by_key(|(_, kept)| kept.read_at)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.kept.remove(&oldest);
            }
        }
        // Most providers answer every agent alike: hold equal answers once.
        let answer = self
            .kept
            .iter()
            .filter(|(other, _)| other.module == key.module)
            .find(|(_, kept)| {
                kept.answer.encoded_len == answer.encoded_len && kept.answer.value == answer.value
            })
            .map_or(answer, |(_, kept)| Arc::clone(&kept.answer));
        self.kept.insert(
            key,
            Kept {
                agent,
                read_at,
                answer,
            },
        );
    }
}

/// One program's read of one provider.
pub(super) struct RunCatalogRead<'a> {
    pub(super) module: &'a str,
    pub(super) entry: &'a Value,
    pub(super) root: &'a Path,
    pub(super) request: Value,
    pub(super) scope: &'a HeadScope,
}

#[derive(Default)]
pub(super) struct RunCatalogCache(Mutex<State>);

impl RunCatalogCache {
    pub(super) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("head_tools.run_catalogs", &self.0);
    }
}

impl RunCatalogCache {
    /// The provider's answer, and whether it was kept from an earlier read.
    /// Concurrent programs with the same key share one read.
    pub(super) async fn read(
        self: &Arc<Self>,
        port: &Arc<dyn Port>,
        read: RunCatalogRead<'_>,
    ) -> Result<(Arc<CatalogAnswer>, bool), ErrorBody> {
        let key = Key {
            module: read.module.to_owned(),
            entry: entry_digest(read.entry),
            scope_ref: read.scope.scope_ref.clone(),
            scope_epoch: read.scope.scope_epoch,
            root: read.root.to_owned(),
            request: read.request.to_string(),
        };
        let pending = {
            let mut state = self.0.lock().unwrap();
            let kept = state.kept.get(&key).and_then(|kept| {
                let age = kept.read_at.elapsed();
                (age < KEEP).then(|| (age, Arc::clone(&kept.answer)))
            });
            if let Some((age, answer)) = kept {
                if age > REFRESH_AFTER && state.current_read(&key).is_none() {
                    tokio::spawn(self.start(&mut state, port, key, &read));
                }
                return Ok((answer, true));
            }
            match state.current_read(&key) {
                Some(pending) => pending,
                None => self.start(&mut state, port, key, &read),
            }
        };
        pending.await.map(|answer| (answer, false))
    }

    fn start(
        self: &Arc<Self>,
        state: &mut State,
        port: &Arc<dyn Port>,
        key: Key,
        read: &RunCatalogRead<'_>,
    ) -> SharedRead {
        state
            .reading
            .retain(|_, reading| reading.read.upgrade().is_some());
        state.last_read += 1;
        let id = state.last_read;
        let agent = read.scope.agent_id.clone();
        let pending = {
            let cache = Arc::clone(self);
            let port = Arc::clone(port);
            let key = key.clone();
            let agent = agent.clone();
            let request = read.request.clone();
            let scope = read.scope.clone();
            async move {
                let read_at = Instant::now();
                let answer =
                    read_full_catalog(port.as_ref(), &key.module, &key.root, request, &scope)
                        .await
                        .map(|answer| Arc::new(CatalogAnswer::from(answer)));
                cache.finish(key, id, agent, read_at, &answer);
                answer
            }
            .boxed()
            .shared()
        };
        state.reading.insert(
            key,
            Reading {
                agent,
                id,
                read: pending.downgrade().expect("a new read has not finished"),
            },
        );
        pending
    }

    fn finish(
        self: &Arc<Self>,
        key: Key,
        id: u64,
        agent: String,
        read_at: Instant,
        answer: &ReadResult,
    ) {
        let mut state = self.0.lock().unwrap();
        // `forget_agent` removes reads in progress as well: their answers may
        // still list a plugin that was switched off meanwhile.
        if state
            .reading
            .get(&key)
            .is_none_or(|reading| reading.id != id)
        {
            return;
        }
        state.reading.remove(&key);
        let Some(answer) = answer
            .as_ref()
            .ok()
            .filter(|answer| is_full_answer(&key, answer))
        else {
            return;
        };
        state.keep(key, agent, read_at, Arc::clone(answer));
        let cache = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::time::sleep_until(read_at + KEEP).await;
            if let Some(cache) = cache.upgrade() {
                cache.0.lock().unwrap().drop_expired(Instant::now());
            }
        });
    }

    /// Drop everything read for `agent`, so its next program asks again.
    pub(super) fn forget_agent(&self, agent: &str) {
        let mut state = self.0.lock().unwrap();
        state.kept.retain(|_, kept| kept.agent != agent);
        state.reading.retain(|_, reading| reading.agent != agent);
    }

    /// Catalog options advertised by this provider's live `role.describe`.
    /// Reuse an answer while the provider entry is unchanged; do not cache failures.
    pub(super) async fn catalog_role(
        self: &Arc<Self>,
        port: &Arc<dyn Port>,
        module: &str,
        entry: &Value,
        root: &Path,
        scope: &HeadScope,
    ) -> Option<CatalogRole> {
        if prefrontal_core::is_self(module) {
            // Core has no such notices, and refuses a describe that core
            // itself sends under a session's scope.
            return Some(CatalogRole::default());
        }
        let entry = entry_digest(entry);
        let known = self.0.lock().unwrap().catalog_roles.get(module).copied();
        if let Some((_, role)) = known.filter(|(known, _)| *known == entry) {
            return Some(role);
        }
        // A task of its own, so a provider that is slow to describe itself
        // delays this program only briefly and is still known to the next one.
        let describe = {
            let cache = Arc::clone(self);
            let port = Arc::clone(port);
            let (module, root, scope) = (module.to_owned(), root.to_owned(), scope.clone());
            tokio::spawn(async move {
                let description = port.scoped_describe(&module, &root, &scope).await.ok()?;
                let provides = |capability| {
                    description["capabilities"]
                        .as_array()
                        .is_some_and(|tags| tags.iter().any(|tag| tag == capability))
                };
                let role = CatalogRole {
                    removed: provides(cortexkit_role_tool_provider::CATALOG_REMOVED),
                    omit: provides(cortexkit_role_tool_provider::CATALOG_TOOLS_OMIT),
                };
                cache
                    .0
                    .lock()
                    .unwrap()
                    .catalog_roles
                    .insert(module, (entry, role));
                Some(role)
            })
        };
        tokio::time::timeout(DESCRIBE_WAIT, describe)
            .await
            .ok()?
            .ok()?
    }

    /// What core answers to `tool.catalog` on a program's own scope. It differs
    /// from the answer on the agent's scope in the modes of its program tools.
    /// Made again only when the tools core serves change.
    pub(super) fn own_answer(&self, modules: &[Value]) -> Result<Arc<CatalogAnswer>, ErrorBody> {
        let served = ServedTools::from_catalog_modules(modules);
        if let Some((_, answer)) = self
            .0
            .lock()
            .unwrap()
            .own
            .as_ref()
            .filter(|(last, _)| *last == served)
        {
            return Ok(Arc::clone(answer));
        }
        let answer = Arc::new(CatalogAnswer::from(answer_program_scope_catalog(&served)?));
        self.0.lock().unwrap().own = Some((served, Arc::clone(&answer)));
        Ok(answer)
    }
}

fn entry_digest(entry: &Value) -> EntryDigest {
    Sha256::digest(entry.to_string().as_bytes()).into()
}

/// Whether an answer is worth keeping: a tool list, rather than a digest or a
/// malformed reply that would fail every program until it expired.
fn is_full_answer(key: &Key, answer: &Value) -> bool {
    let request: Value = serde_json::from_str(&key.request).unwrap_or(Value::Null);
    !is_digest_only_answer(answer)
        && answer["tools"].is_array()
        && presets_from_answer(&key.module, answer, request["preset"].as_str()).is_ok()
}

/// Read a provider's catalog live. A provider may answer the first read with
/// its digest alone; the second one asks again for the tools.
pub(super) async fn read_full_catalog(
    port: &dyn Port,
    module: &str,
    root: &Path,
    request: Value,
    scope: &HeadScope,
) -> Result<Value, ErrorBody> {
    let answer = port
        .scoped_run_catalog(module, root, request.clone(), scope)
        .await?;
    if is_digest_only_answer(&answer) {
        port.scoped_run_catalog(module, root, request, scope).await
    } else {
        Ok(answer)
    }
}
