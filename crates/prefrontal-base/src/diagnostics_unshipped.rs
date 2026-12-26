//! Periodic git-backed diagnosis of settled work that has not reached a shipping branch.
//! Requests read only the last completed snapshot; neither git nor the scan runs there.

use crate::awake_time::AwakeTime;
use crate::core_config::AppliedSettings;
use crate::diagnostics_findings::MAX_SAMPLES;
use crate::worktree;
use crate::worktree::shipping_proofs::{LandingProof, ShippingProofs};
use prefrontal_core::held_memory::HeldBytes;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::{
    diagnostics::SettledWorkRow,
    unshipped_work_notices::{UnshippedCase, UnshippedSweep},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const GRACE_MS: i64 = 12 * 60 * 60 * 1_000;
const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
// Two weeks covers recent release work without rescanning the full settled history.
const SETTLEMENT_WINDOW_MS: i64 = 14 * DAY_MS;
const PASS_LIMIT: usize = 200;
// Shipping changes rarely need an immediate warning; five minutes bounds staleness
// without repeating repository discovery on every pass of core's 30-second
// background maintenance loop, which is what launches this check.
const REFRESH_INTERVAL: Duration = Duration::from_secs(5 * 60);
const CHECK: &str = "unshipped_settled_work";
const WAITING: &str = "waiting_on_campaign_branch";
const CUT: &str = "Prefrontal's first sweep of the last 14 days of settled work since it started hasn't finished, so older settlements aren't checked yet";

type DefaultTips = (String, String, Option<(String, String)>);
type CacheKey = (String, String, Option<String>, Option<String>);

fn cache_key(row: &SettledWorkRow) -> CacheKey {
    (
        row.repo_path.clone(),
        row.merged_ref.clone(),
        row.dispatch_base.clone(),
        row.campaign_id.as_ref().map(|_| row.holding_ref.clone()),
    )
}

type Refs = Arc<[(String, String)]>;

#[derive(Clone)]
struct Containment {
    // Shared: a repository's settled rows are all checked against the same long list.
    refs: Refs,
    // One containing ref is enough, including when it carries equivalent patches.
    witness: Option<(String, String)>,
    // Keep landing evidence separate so a ref move rechecks its reachability.
    landing: Option<LandingProof>,
}

impl Containment {
    fn check(
        previous: Option<&Self>,
        refs: &[(String, String)],
        mut contains: impl FnMut(&[(String, String)]) -> Result<bool, String>,
        mut fast_forward: impl FnMut(&str, &str) -> bool,
    ) -> Result<Self, String> {
        if let Some(previous) = previous {
            if *previous.refs == *refs {
                return Ok(previous.clone());
            }
            if let Some((name, old)) = &previous.witness {
                if let Some((_, new)) = refs.iter().find(|(reference, _)| reference == name) {
                    if old == new || fast_forward(old, new) {
                        return Ok(Self {
                            refs: refs.into(),
                            witness: Some((name.clone(), new.clone())),
                            landing: None,
                        });
                    }
                }
            }
        }
        let candidates: Vec<_> = refs
            .iter()
            .filter(|reference| {
                // A negative comparison remains valid for unchanged commit IDs.
                previous.is_none_or(|old| old.witness.is_some() || !old.refs.contains(reference))
            })
            .cloned()
            .collect();
        // The default branch is first in the snapshot. Proving it alone avoids
        // a walk over all tips and then more walks to recover the same witness.
        // If that probe misses or errors, the full search can still ship the row.
        if let Some(default) = refs.first() {
            if candidates.first() == Some(default)
                && candidates.iter().skip(1).any(|(_, tip)| tip != &default.1)
                && matches!(contains(std::slice::from_ref(default)), Ok(true))
            {
                return Ok(Self {
                    refs: refs.into(),
                    witness: Some(default.clone()),
                    landing: None,
                });
            }
        }
        let mut witness = None;
        if !candidates.is_empty() && contains(&candidates)? {
            // Localize a positive proof once, not on every subsequent ref move.
            // Equal tips need no additional walk to choose their witness.
            let mut seen = HashSet::new();
            let unique: Vec<_> = candidates
                .into_iter()
                .filter(|(_, tip)| seen.insert(tip.clone()))
                .collect();
            let mut possible = unique.as_slice();
            while possible.len() > 1 {
                let (left, right) = possible.split_at(possible.len() / 2);
                possible = if contains(left)? { left } else { right };
            }
            witness = possible.first().cloned();
        }
        Ok(Self {
            refs: refs.into(),
            witness,
            landing: None,
        })
    }
}

struct ShippingTips {
    default: String,
    upstream: Option<String>,
    refs: Vec<(String, String)>,
    local_branches: HashMap<String, (String, String)>,
}

impl ShippingTips {
    fn campaign_tip(&self, row: &SettledWorkRow) -> Option<&(String, String)> {
        row.campaign_id.as_ref()?;
        let tip = self.local_branches.get(&row.holding_ref)?;
        (!self.refs.iter().any(|(name, _)| name == &row.holding_ref)).then_some(tip)
    }
}

impl From<DefaultTips> for ShippingTips {
    fn from((branch, tip, upstream): DefaultTips) -> Self {
        let mut refs = vec![(branch.clone(), tip)];
        if let Some(upstream) = &upstream {
            refs.push(upstream.clone());
        }
        Self {
            default: branch,
            upstream: upstream.map(|(reference, _)| reference),
            refs,
            local_branches: HashMap::new(),
        }
    }
}

#[derive(Default)]
struct Sweep {
    after: Option<(i64, String)>,
    first_complete: bool,
    rows: HashMap<String, SettledWorkRow>,
    seen: HashSet<String>,
    shipping: HashMap<String, Result<ShippingTips, String>>,
}

/// Tell the live agents on this computer about their unshipped work, and
/// return the items that have such an agent.
fn tell_owners(
    store: &AlfonsoCoreStore,
    sweep: &Sweep,
    unshipped: &[(&SettledWorkRow, &ShippingTips, i64)],
    unjudged: &HashSet<&str>,
    now: i64,
) -> HashSet<String> {
    let cases: Vec<_> = unshipped
        .iter()
        .map(|(row, _, _)| UnshippedCase {
            item: row.work_item_id.clone(),
            commit: row.merged_ref.clone(),
            title: row.title.clone(),
            repo_path: row.repo_path.clone(),
            settled_at_ms: row.settled_at,
        })
        .collect();
    let listed: HashSet<_> = cases.iter().map(|case| case.item.as_str()).collect();
    let left = |item: &str, commit: &str| match sweep.rows.get(item) {
        // Until the first sweep ends, a missing row may just not be read yet.
        None => sweep.first_complete,
        Some(row) => {
            row.merged_ref != commit || !(listed.contains(item) || unjudged.contains(item))
        }
    };
    let told = store.tell_unshipped_work(
        &UnshippedSweep {
            cases: &cases,
            left: &left,
            complete: sweep.first_complete,
        },
        now,
    );
    match told {
        Ok(told) => {
            for (agent, error) in told.failed {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: unshipped work notice for {agent}: {error}"
                );
            }
            told.owned
        }
        // If the notices fail, the finding is the only place left to report the work.
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: unshipped work notices: {error}");
            HashSet::new()
        }
    }
}

#[derive(Default)]
pub struct State {
    containment: Mutex<HashMap<CacheKey, Containment>>,
    proofs: Mutex<HashMap<String, ShippingProofs>>,
    sweep: Mutex<Sweep>,
    missing_release_logged: Mutex<HashSet<String>>,
    snapshot: Mutex<Vec<Value>>,
    last_started: Mutex<Option<Instant>>,
    requested: AtomicBool,
}

impl State {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured(
            "diagnostics.containments",
            &self.containment,
            |containment, meter| {
                let each = std::mem::size_of::<(CacheKey, Containment)>();
                let content: usize = containment
                    .iter()
                    .map(|(key, value)| {
                        key.held_bytes(meter)
                            + value.refs.held_bytes(meter)
                            + value.witness.held_bytes(meter)
                    })
                    .sum();
                (containment.len(), content + containment.capacity() * each)
            },
        );
        report.collection("diagnostics.shipping_proofs", &self.proofs);
        report.collection("diagnostics.unshipped", &self.snapshot);
        report.collection(
            "diagnostics.missing_release_log",
            &self.missing_release_logged,
        );
        report.measured(
            "diagnostics.unshipped_sweep",
            &self.sweep,
            |sweep, meter| {
                let rows = sweep.rows.len() * std::mem::size_of::<(String, SettledWorkRow)>();
                // A row is a handful of ids beside its key.
                let ids: usize = sweep.rows.keys().map(|id| id.held_bytes(meter)).sum();
                (
                    sweep.rows.len() + sweep.seen.len(),
                    rows + ids * 6 + sweep.seen.held_bytes(meter),
                )
            },
        );
    }
}

impl State {
    pub fn request_refresh(&self) {
        self.requested.store(true, Ordering::Release);
    }

    pub fn request_if_settlement_in_window(
        &self,
        store: &AlfonsoCoreStore,
        item: &str,
        new_operation: Option<&str>,
    ) {
        let now = crate::clock::now_ms();
        if store
            .diagnostics_settlement_in_window(
                item,
                new_operation,
                now - SETTLEMENT_WINDOW_MS,
                now - GRACE_MS,
            )
            .unwrap_or(false)
        {
            self.request_refresh();
        }
    }

    pub fn refresh_due(&self, at: Instant) -> bool {
        self.requested.load(Ordering::Acquire)
            || self
                .last_started
                .lock()
                .expect("unshipped cadence poisoned")
                .is_none_or(|last| at.saturating_duration_since(last) >= REFRESH_INTERVAL)
    }

    pub fn findings(&self) -> Vec<Value> {
        self.snapshot
            .lock()
            .expect("unshipped snapshot poisoned")
            .clone()
    }

    pub fn refresh(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        config: &AppliedSettings,
    ) -> Result<(), String> {
        self.refresh_at(store, now, config, Instant::now())
    }

    fn refresh_at(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        config: &AppliedSettings,
        at: Instant,
    ) -> Result<(), String> {
        *self
            .last_started
            .lock()
            .expect("unshipped cadence poisoned") = Some(at);
        self.requested.store(false, Ordering::Release);
        let proofs = RefCell::new(self.proofs.lock().expect("unshipped patch index poisoned"));
        let mut registered = Default::default();
        self.refresh_with_proofs(
            store,
            now,
            |repo| {
                let remotes = worktree::configured_remotes(repo)?;
                let snapshot = worktree::git_discovery::shipping_branch_snapshot(repo)?;
                let branch = snapshot.default_branch(repo)?;
                let branches = snapshot.tips;
                proofs.borrow_mut().entry(repo.to_owned()).or_default()
                    .set_remapped_graph(snapshot.remapped_graph);
                let pushed_branch = |reference: &str| {
                    remotes.iter().any(|remote| {
                        reference
                            .strip_prefix(&format!("refs/remotes/{remote}/"))
                            .is_some_and(|branch| !branch.is_empty() && branch != "HEAD")
                    })
                };
                let local = |branch: &str| branches.get(&format!("refs/heads/{branch}"));
                let upstream = |branch: &str| {
                    let configured = &local(branch)?.upstream;
                    let reference = if configured.starts_with("refs/remotes/") {
                        configured.clone()
                    } else {
                        format!("refs/remotes/origin/{branch}")
                    };
                    if pushed_branch(&reference) {
                        branches
                            .get(&reference)
                            .map(|tip| (reference, tip.commit.clone()))
                    } else {
                        None
                    }
                };
                let tip = local(&branch)
                    .ok_or_else(|| format!("default branch {branch} disappeared in {repo}"))?
                    .commit
                    .clone();
                let default_upstream = upstream(&branch);
                let mut shipping = ShippingTips::from((branch, tip, default_upstream));
                let view = config.delivered_or_persons_from_blocking(Path::new(repo), &mut registered)
                    .ok_or_else(|| "project settings have not been delivered".to_owned())?;
                let releases = view.get("release_branches")
                    .and_then(Value::as_array);
                let mut missing = Vec::new();
                for branch in releases.into_iter().flatten().filter_map(Value::as_str) {
                    if shipping.refs.iter().any(|(reference, _)| reference == branch) {
                        continue;
                    }
                    let tip = match local(branch) {
                        Some(tip) => tip.commit.clone(),
                        None => {
                            missing.push(branch);
                            continue;
                        }
                    };
                    shipping.refs.push((branch.to_owned(), tip));
                    if let Some(upstream) = upstream(branch) {
                        if !shipping.refs.contains(&upstream) {
                            shipping.refs.push(upstream);
                        }
                    }
                }
                if !missing.is_empty()
                    && self
                        .missing_release_logged
                        .lock()
                        .expect("unshipped release log poisoned")
                        .insert(repo.to_owned())
                {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: unshipped work ignoring missing release branches in {repo}: {}",
                        missing.join(", ")
                    );
                }
                // Workers cannot push. A configured remote's branch therefore
                // records deliberate integration, even when the default branch
                // lags. Orphan tracking namespaces are not evidence of a push.
                for (reference, tip) in &branches {
                    if pushed_branch(reference)
                        && !shipping.refs.iter().any(|(name, _)| name == reference)
                    {
                        shipping.refs.push((reference.clone(), tip.commit.clone()));
                    }
                }
                shipping.local_branches = branches
                    .into_iter()
                    .filter_map(|(reference, tip)| {
                        let branch = reference.strip_prefix("refs/heads/")?.to_owned();
                        Some((branch, (reference, tip.commit)))
                    })
                    .collect();
                Ok(shipping)
            },
            |repo, merged_ref, tips, base| {
                proofs.borrow_mut().entry(repo.to_owned()).or_default().contains(repo, merged_ref, tips, base)
            },
            |repo, deliveries, tips| {
                proofs.borrow_mut().entry(repo.to_owned()).or_default().landing_witnesses(repo, deliveries, tips)
            },
        )?;
        let mut proofs = proofs.into_inner();
        let sweep = self.sweep.lock().expect("unshipped sweep poisoned");
        let mut live: HashMap<&str, (HashSet<_>, HashSet<_>)> = HashMap::new();
        for row in sweep.rows.values() {
            let (deliveries, refs) = live.entry(&row.repo_path).or_default();
            if let Some(base) = &row.dispatch_base {
                deliveries.insert((
                    row.merged_ref.to_ascii_lowercase(),
                    base.to_ascii_lowercase(),
                ));
            }
            if let Some(Ok(shipping)) = sweep.shipping.get(&row.repo_path) {
                if let Some((name, _)) = shipping.campaign_tip(row) {
                    refs.insert(name.clone());
                }
            }
        }
        proofs.retain(|repo, index| {
            let Some((deliveries, refs)) = live.get_mut(repo.as_str()) else {
                return false;
            };
            if let Some(Ok(shipping)) = sweep.shipping.get(repo) {
                refs.extend(shipping.refs.iter().map(|(name, _)| name.clone()));
            }
            index.retain(deliveries, refs);
            true
        });
        Ok(())
    }

    #[cfg(test)]
    fn refresh_with(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        shipping_tips: impl FnMut(&str) -> Result<ShippingTips, String>,
        contains: impl FnMut(&str, &str, &[(String, String)], Option<&str>) -> Result<bool, String>,
    ) -> Result<(), String> {
        self.refresh_with_proofs(store, now, shipping_tips, contains, |_, rows, _| {
            Ok(vec![None; rows.len()])
        })
    }

    fn refresh_with_proofs(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        mut shipping_tips: impl FnMut(&str) -> Result<ShippingTips, String>,
        mut contains: impl FnMut(&str, &str, &[(String, String)], Option<&str>) -> Result<bool, String>,
        mut landing_witnesses: impl FnMut(
            &str,
            &[(&str, &str)],
            &[(String, String)],
        ) -> Result<Vec<Option<LandingProof>>, String>,
    ) -> Result<(), String> {
        // Walk backward through the recorded sleeps to keep 14 waking days
        // of settlements, even on the first pass after core restarts.
        let mut since = now.saturating_sub(SETTLEMENT_WINDOW_MS);
        for (from, to) in AwakeTime::load(store).sleeps(now).into_iter().rev() {
            // Nobody knows how long this one was, and all old work must not come back for it.
            if from == 0 {
                continue;
            }
            let to = to.min(now);
            if to > since {
                since = since.saturating_sub(to.saturating_sub(from).max(0));
            }
        }
        let before = now.saturating_sub(GRACE_MS);
        let mut sweep = self.sweep.lock().expect("unshipped sweep poisoned");
        // One extra row detects the end of a sweep without a count or git walk.
        let mut rows = store.diagnostics_settled_work(
            since,
            before,
            PASS_LIMIT + 1,
            sweep.after.as_ref().map(|(time, id)| (*time, id.as_str())),
        )?;
        let more = rows.len() > PASS_LIMIT;
        rows.truncate(PASS_LIMIT);
        sweep.after = if more {
            rows.last()
                .map(|row| (row.settled_at, row.work_item_id.clone()))
        } else {
            None
        };
        rows.retain(|row| {
            if row.dispatch_base.as_deref().is_some_and(|base| {
                worktree::is_full_sha(base) && base.eq_ignore_ascii_case(&row.merged_ref)
            }) {
                // Settling at the dispatch commit delivered no commits, so there is nothing to ship.
                sweep.rows.remove(&row.work_item_id);
                return false;
            }
            true
        });
        for row in &rows {
            sweep.seen.insert(row.work_item_id.clone());
            sweep.rows.insert(row.work_item_id.clone(), row.clone());
        }
        if !more {
            // Retire settlements that became ineligible or disappeared since the
            // preceding sweep, then start again at the newest row next pass.
            let seen = std::mem::take(&mut sweep.seen);
            sweep.rows.retain(|id, _| seen.contains(id));
            sweep.first_complete = true;
        }
        sweep
            .rows
            .retain(|_, row| row.settled_at >= since && row.settled_at < before);
        let cut = !sweep.first_complete;
        let mut cache = self.containment.lock().expect("unshipped cache poisoned");
        let mut advances = HashMap::new();
        let mut groups = BTreeMap::new();
        // Off-page repositories keep their last snapshot until their next visit.
        // A changed tip still invalidates all retained outcomes for its repository.
        let live_repos: HashSet<_> = sweep
            .rows
            .values()
            .map(|row| row.repo_path.clone())
            .collect();
        sweep.shipping.retain(|repo, _| live_repos.contains(repo));
        let page_repos: HashSet<_> = rows.iter().map(|row| &row.repo_path).collect();
        for repo in page_repos {
            sweep.shipping.insert(repo.clone(), shipping_tips(repo));
        }
        let eligible: HashSet<_> = sweep.rows.values().map(cache_key).collect();
        cache.retain(|key, _| eligible.contains(key));
        let mut landing_candidates: HashMap<_, Vec<_>> = HashMap::new();
        let mut ref_lists: HashSet<Refs> = HashSet::new();
        for row in &rows {
            let shipping = match &sweep.shipping[&row.repo_path] {
                Ok(shipping) => shipping,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: unshipped work shipping refs for {}: {error}",
                        row.repo_path
                    );
                    continue;
                }
            };
            let key = cache_key(row);
            let campaign_tip = shipping.campaign_tip(row);
            // A campaign tip is the last candidate, so any shipping witness wins.
            let mut refs = Cow::Borrowed(shipping.refs.as_slice());
            if let Some(tip) = campaign_tip {
                refs.to_mut().push(tip.clone());
            }
            let previous = cache.get(&key).filter(|entry| {
                // A waiting proof cannot tell whether a changed shipping ref now
                // contains the delivery, even if the campaign tip still does.
                !entry.witness.as_ref().is_some_and(|witness| {
                    campaign_tip.is_some_and(|(branch, _)| &witness.0 == branch)
                        && entry.refs.strip_suffix(std::slice::from_ref(witness))
                            != Some(shipping.refs.as_slice())
                })
            });
            let mut outcome = match Containment::check(
                previous,
                &refs,
                |tips| {
                    contains(
                        &row.repo_path,
                        &row.merged_ref,
                        tips,
                        row.dispatch_base.as_deref(),
                    )
                },
                |old, new| {
                    *advances
                        .entry((row.repo_path.clone(), old.to_owned(), new.to_owned()))
                        .or_insert_with(|| {
                            worktree::is_ancestor(&row.repo_path, old, new).unwrap_or(false)
                        })
                },
            ) {
                Ok(outcome) => outcome,
                Err(error) => {
                    cache.remove(&key);
                    // A missing repository or object is not evidence of non-containment.
                    // Retry it next pass instead of caching an unverified warning.
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: unshipped work {}: {error}",
                        row.work_item_id
                    );
                    continue;
                }
            };
            match ref_lists.get(&outcome.refs) {
                Some(shared) => outcome.refs = shared.clone(),
                None => drop(ref_lists.insert(outcome.refs.clone())),
            }
            if outcome.witness.is_none() || outcome.witness.as_ref() == campaign_tip {
                if let Some(base) = row.dispatch_base.as_deref() {
                    landing_candidates
                        .entry(row.repo_path.as_str())
                        .or_default()
                        .push((
                            (key.clone(), row.work_item_id.as_str()),
                            (row.merged_ref.as_str(), base),
                        ));
                }
            }
            cache.insert(key, outcome);
        }
        for (repo, candidates) in landing_candidates {
            let Ok(shipping) = &sweep.shipping[repo] else {
                continue;
            };
            let (keys, ranges): (Vec<_>, Vec<_>) = candidates.into_iter().unzip();
            let default_tips = &shipping.refs[..1 + usize::from(shipping.upstream.is_some())];
            match landing_witnesses(repo, &ranges, default_tips) {
                Ok(witnesses) => {
                    for ((key, item_id), proof) in keys.into_iter().zip(witnesses) {
                        let outcome = cache.get_mut(&key).expect("checked landing candidate");
                        if let Some(proof) = proof.as_ref().filter(|_| proof != outcome.landing) {
                            tracing::debug!(item_id, proof_kind = proof.kind(), witnesses = ?proof.witnesses(), "settled work shipped by landing proof");
                        }
                        outcome.landing = proof;
                    }
                }
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: unshipped work landing proof for {repo}: {error}"
                ),
            }
        }
        let mut retained: Vec<_> = sweep.rows.values().collect();
        retained.sort_by(|left, right| {
            right
                .settled_at
                .cmp(&left.settled_at)
                .then_with(|| right.work_item_id.cmp(&left.work_item_id))
        });
        let mut waiting: BTreeMap<(&str, &str), Vec<&SettledWorkRow>> = BTreeMap::new();
        let mut unshipped = Vec::new();
        let mut unjudged = HashSet::new();
        for row in retained {
            let Some(Ok(shipping)) = sweep.shipping.get(&row.repo_path) else {
                unjudged.insert(row.work_item_id.as_str());
                continue;
            };
            let campaign_tip = shipping.campaign_tip(row);
            let Some(outcome) = cache.get(&cache_key(row)).filter(|entry| {
                entry
                    .refs
                    .iter()
                    .eq(shipping.refs.iter().chain(campaign_tip))
            }) else {
                unjudged.insert(row.work_item_id.as_str());
                continue;
            };
            if outcome.landing.is_some() {
                continue;
            }
            let unshipped_since = match outcome.witness.as_ref() {
                None => row.settled_at,
                Some(witness) if Some(witness) == campaign_tip => match row.campaign_closed_at {
                    Some(closed_at) if closed_at < before => closed_at,
                    Some(_) => continue,
                    None => {
                        waiting
                            .entry((&row.repo_path, &row.holding_ref))
                            .or_default()
                            .push(row);
                        continue;
                    }
                },
                Some(_) => continue,
            };
            unshipped.push((row, shipping, unshipped_since));
        }
        let told = tell_owners(store, &sweep, &unshipped, &unjudged, now);
        // The agent that finished the work hears about it directly. A finding
        // is for the work nobody here would hear about.
        for (row, shipping, unshipped_since) in unshipped {
            if told.contains(&row.work_item_id) {
                continue;
            }
            // An item settled on a bare commit has no branch to name. One finding
            // covers all of them in a repository; keyed by commit, every item
            // would be a new finding of its own.
            let holding_branch =
                Some(&row.holding_ref).filter(|reference| !worktree::is_full_sha(reference));
            let (_, oldest, rows) = groups
                .entry((&row.repo_path, holding_branch))
                .or_insert_with(|| (shipping, unshipped_since, Vec::new()));
            *oldest = (*oldest).min(unshipped_since);
            rows.push(row);
        }
        let mut findings = Vec::new();
        for ((repo, holding_branch), (shipping, oldest_unshipped_since, rows)) in groups {
            let default = &shipping.default;
            let first = rows.iter().map(|row| row.settled_at).min().unwrap();
            let last = rows.iter().map(|row| row.settled_at).max().unwrap();
            let oldest_age_days = now.saturating_sub(oldest_unshipped_since) / DAY_MS;
            let samples: Vec<Value> = rows
                .iter()
                .take(MAX_SAMPLES)
                .map(|row| {
                    let mut sample = json!({
                        "work_item_id": row.work_item_id,
                        "title": row.title,
                        "settled_at_ms": row.settled_at,
                        "merged_ref": row.merged_ref,
                        "repository": repo,
                        "holding_ref": row.holding_ref,
                        "default_branch": default,
                    });
                    if let Some(reference) = &shipping.upstream {
                        sample["upstream_ref"] = json!(reference);
                    }
                    sample
                })
                .collect();
            let mut summary = format!(
                "{} settled work item{} in {repo} {} not reached {default} more than 12 hours after settling",
                rows.len(),
                if rows.len() == 1 { "" } else { "s" },
                if rows.len() == 1 { "has" } else { "have" }
            );
            if cut {
                summary.push_str(&format!(" ({CUT})"));
            }
            let items = rows
                .iter()
                .take(samples.len())
                .map(|row| format!("{} ({:?}, {})", row.work_item_id, row.title, row.merged_ref))
                .collect::<Vec<_>>()
                .join(", ");
            summary.push_str(&format!(". Items: {items}"));
            if rows.len() > samples.len() {
                summary.push_str(&format!(" and {} more", rows.len() - samples.len()));
            }
            summary.push('.');
            findings.push(json!({
                "check": CHECK,
                "key": serde_json::to_string(&(&repo, &holding_branch)).unwrap(),
                "severity": if oldest_age_days >= 3 { "error" } else { "warn" },
                "count": oldest_age_days,
                "first_seen_ms": first,
                "last_seen_ms": last,
                "summary": summary,
                // Shipping destinations are comparison targets, not the item's holding ref.
                "checked_refs": shipping.refs.iter().map(|(name, _)| name).collect::<Vec<_>>(),
                "samples": samples,
                // A settle recorded on the default branch itself means the commit
                // it named has since left that branch (history was rewritten), so
                // there is nothing to merge.
                "hint": match holding_branch {
                    Some(branch) if branch == default => format!("the commits these items settled on are no longer on {default}: restamp each item to the commit that now carries its work, or settle it unintegrated if the work was dropped"),
                    Some(branch) => format!("merge {branch} into {default} and deploy, or settle the items unintegrated if they were abandoned"),
                    None => format!("merge the named commits into {default} and deploy, or settle the items unintegrated if they were abandoned. If the project ships from other branches, list them in its release_branches setting"),
                },
            }));
        }
        if cut && findings.is_empty() {
            // Until the first sweep ends, older settlements remain unknown.
            findings.push(json!({
                "check": CHECK,
                "key": "scan_limit",
                "severity": "warn",
                "count": 1,
                "first_seen_ms": now,
                "last_seen_ms": now,
                "summary": CUT,
                "samples": [],
                "hint": "Later passes check the rest, 200 at a time; this clears by itself when the first sweep finishes",
            }));
        }
        for ((repo, branch), rows) in waiting {
            let first = rows.last().unwrap().settled_at;
            let last = rows[0].settled_at;
            let campaign_ids: BTreeSet<_> = rows
                .iter()
                .filter_map(|row| row.campaign_id.as_deref())
                .collect();
            let samples: Vec<_> = rows
                .iter()
                .take(MAX_SAMPLES)
                .map(|row| {
                    json!({
                        "campaign_id": row.campaign_id,
                        "work_item_id": row.work_item_id,
                        "title": row.title,
                        "settled_at_ms": row.settled_at,
                        "merged_ref": row.merged_ref,
                    })
                })
                .collect();
            findings.push(json!({
                "check": WAITING,
                "key": serde_json::to_string(&(repo, branch)).unwrap(),
                "severity": "info",
                "count": rows.len(),
                "first_seen_ms": first,
                "last_seen_ms": last,
                "repository": repo,
                "integration_ref": branch,
                "campaign_ids": campaign_ids,
                "oldest_age_ms": now.saturating_sub(first),
                "summary": format!("{} settled slice(s) of open campaigns wait on their integration branch {branch} in {repo}", rows.len()),
                "samples": samples,
                "hint": "Nothing to do yet: these ship when the campaign's branch merges into main. If a campaign was abandoned, close it; its slices are then reported as unshipped",
            }));
        }
        *self.snapshot.lock().expect("unshipped snapshot poisoned") = findings;
        Ok(())
    }
}

#[cfg(test)]
#[path = "diagnostics_unshipped_tests.rs"]
mod tests;
