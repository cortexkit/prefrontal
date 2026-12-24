//! Complete last-published records for reconnect. The sync loop can discard its
//! comparison baseline to force another publication without losing these records.

use super::{AcceptedApply, RunScopeChange, SyncedView};
use crate::scope_bind_proof::EPOCH_IN_USE;
use prefrontal_core::held_memory::HeldBytes;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use subc_client_rs::ScopeCallError;
use subc_protocol::scope::{
    ScopeEnd, ScopeEndOutcome, ScopeKind, ScopeRecord, ScopeRecordOutcome, ScopeRecordResult,
};
use tokio::sync::watch;

const EPOCH_ENDED: &str = "scope_epoch_ended";
type Records = HashMap<String, Arc<ScopeRecord>>;

#[derive(Default)]
pub(super) struct ResumeImage(Mutex<ImageState>);

impl ResumeImage {
    pub(super) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("scopes.resume_records", &self.0, |image, meter| {
            let mut records = 0;
            for (id, record) in image.full_records.iter().chain(&image.current) {
                records += std::mem::size_of::<(String, Arc<ScopeRecord>)>() + id.held_bytes(meter);
                if meter.first_visit(Arc::as_ptr(record)) {
                    records += std::mem::size_of::<ScopeRecord>()
                        + prefrontal_core::held_memory::serialized_bytes(&**record);
                }
            }
            (image.full_records.len() + image.current.len(), records)
        });
    }
}

#[derive(Default)]
struct ImageState {
    full_generation: Option<u64>,
    // Busy replacement needs the complete records behind the last full sync's
    // scope view, not the pending replacement records or later apply changes.
    full_records: Records,
    current: Records,
    pending_syncs: BTreeSet<u64>,
    // A delta only needs replay while a lower-generation sync can still reply.
    deltas: BTreeMap<u64, ApplyEffect>,
}

impl ImageState {
    fn prune_deltas(&mut self) {
        if let Some(&oldest) = self.pending_syncs.first() {
            let floor = oldest.max(self.full_generation.unwrap_or_default());
            self.deltas.retain(|&generation, _| generation > floor);
        } else {
            self.deltas.clear();
        }
    }
}

enum ApplyEffect {
    Open(Arc<ScopeRecord>),
    End(ScopeEnd),
}

impl ApplyEffect {
    fn write_to(&self, records: &mut Records) {
        match self {
            Self::Open(record) => {
                records.insert(record.scope_ref.clone(), Arc::clone(record));
            }
            Self::End(end) => {
                if records
                    .get(&end.scope_ref)
                    .is_some_and(|record| record.scope_epoch == end.scope_epoch)
                {
                    records.remove(&end.scope_ref);
                }
            }
        }
    }
}

impl ResumeImage {
    // Register the full publication before releasing the publication lock. An
    // apply can finish as soon as that lock is released, before the sync reply.
    pub(super) fn begin_sync(&self, generation: u64) -> SyncPublication<'_> {
        self.0.lock().unwrap().pending_syncs.insert(generation);
        SyncPublication {
            image: self,
            generation,
        }
    }

    /// Record confirmed effects for reconnect. Return whether the loop can
    /// update the scope set it uses to skip unchanged publications.
    pub(super) fn record_apply(
        &self,
        generation: u64,
        change: &RunScopeChange,
        reply: &Result<AcceptedApply, ScopeCallError>,
    ) -> bool {
        let confirmed = reply.as_ref().is_ok_and(|reply| {
            reply.generation == generation && apply_fully_confirmed(change, reply)
        });
        let effect = if confirmed {
            match change {
                RunScopeChange::Open(record) => ApplyEffect::Open(Arc::new(record.clone())),
                RunScopeChange::End(end) => ApplyEffect::End(end.clone()),
            }
        } else if let Some(end) = ended_refusal(generation, change, reply) {
            ApplyEffect::End(end)
        } else {
            return confirmed;
        };
        let mut state = self.0.lock().unwrap();
        if state.full_generation.is_some_and(|full| generation <= full) {
            return confirmed;
        }
        // Applies complete under the publication lock, so the latest one can
        // update the image directly. Keep a copy only if a full sync could
        // otherwise overwrite its effect when that sync's reply arrives.
        if state.full_generation.is_some() {
            effect.write_to(&mut state.current);
        }
        if state
            .pending_syncs
            .first()
            .is_some_and(|&sync| generation > sync)
        {
            state.deltas.insert(generation, effect);
        }
        confirmed
    }

    pub(super) fn records(&self) -> Option<HashMap<String, ScopeRecord>> {
        let state = self.0.lock().unwrap();
        state.full_generation.map(|_| {
            state
                .current
                .iter()
                .map(|(key, record)| (key.clone(), (**record).clone()))
                .collect()
        })
    }

    pub(super) fn has_record_at(&self, scope_ref: &str, scope_epoch: u64) -> bool {
        self.0
            .lock()
            .unwrap()
            .current
            .get(scope_ref)
            .is_some_and(|record| record.scope_epoch == scope_epoch)
    }
    pub(super) fn publish_sync(
        &self,
        generation: u64,
        set: &[ScopeRecord],
        results: &[ScopeRecordResult],
        rejected_registrations: &HashSet<&str>,
        synced: &watch::Sender<SyncedView>,
    ) {
        let mut state = self.0.lock().unwrap();
        if state.full_generation.is_some_and(|full| generation <= full) {
            return;
        }
        let (records, refused) =
            retained_full_set(&state.full_records, set, results, rejected_registrations);
        let scopes = records
            .iter()
            .map(|(key, record)| (key.clone(), record.scope_epoch))
            .collect();
        state.full_generation = Some(generation);
        state.current = records.clone();
        state.full_records = records;
        state.prune_deltas();
        let ImageState {
            current, deltas, ..
        } = &mut *state;
        for effect in deltas.values() {
            effect.write_to(current);
        }
        synced.send_modify(|view| {
            view.scopes = scopes;
            view.refused = refused;
        });
    }
}

pub(super) struct SyncPublication<'a> {
    image: &'a ResumeImage,
    generation: u64,
}

#[cfg(test)]
impl SyncPublication<'_> {
    fn publish(
        &self,
        set: &[ScopeRecord],
        results: &[ScopeRecordResult],
        synced: &watch::Sender<SyncedView>,
    ) {
        self.image
            .publish_sync(self.generation, set, results, &HashSet::new(), synced);
    }
}

impl Drop for SyncPublication<'_> {
    fn drop(&mut self) {
        // A cancelled or refused sync cannot overwrite the image. Do not keep
        // replay entries alive just because the sync never called `publish`.
        let mut state = self.image.0.lock().unwrap();
        state.pending_syncs.remove(&self.generation);
        state.prune_deltas();
    }
}

fn retained_full_set(
    previous: &Records,
    set: &[ScopeRecord],
    results: &[ScopeRecordResult],
    rejected_registrations: &HashSet<&str>,
) -> (Records, HashMap<String, (u64, String)>) {
    let mut refused: HashMap<_, _> = results
        .iter()
        .filter(|result| result.outcome == ScopeRecordOutcome::Refused)
        .map(|result| {
            (
                result.scope_ref.clone(),
                (
                    result.scope_epoch,
                    result.code.clone().unwrap_or_else(|| "unknown".into()),
                ),
            )
        })
        .collect();
    let busy_heads: HashSet<_> = set
        .iter()
        .filter(|record| {
            record.kind == ScopeKind::Head
                && previous.contains_key(&record.scope_ref)
                && (rejected_registrations.contains(record.scope_ref.as_str())
                    || refused
                        .get(&record.scope_ref)
                        .is_some_and(|(_, code)| code == EPOCH_IN_USE))
        })
        .map(|record| record.scope_ref.as_str())
        .collect();
    let mut records = HashMap::with_capacity(set.len());
    for record in set {
        let reference = &record.scope_ref;
        // A busy replacement can leave its previously published children live.
        // Keep the old records, including their links to the held parent epoch.
        let held = previous.get(reference).filter(|old| {
            busy_heads.contains(reference.as_str())
                || (record
                    .parent
                    .as_ref()
                    .is_some_and(|parent| busy_heads.contains(parent.scope_ref.as_str()))
                    && old.scope_epoch == record.scope_epoch
                    && !refused
                        .get(reference)
                        .is_some_and(|(_, code)| code == EPOCH_ENDED))
        });
        if let Some(held) = held {
            records.insert(reference.clone(), Arc::clone(held));
            refused.remove(reference);
        } else if !refused.contains_key(reference) {
            records.insert(reference.clone(), Arc::new(record.clone()));
        }
    }
    (records, refused)
}

fn ended_refusal(
    generation: u64,
    change: &RunScopeChange,
    reply: &Result<AcceptedApply, ScopeCallError>,
) -> Option<ScopeEnd> {
    let (reference, epoch) = match change {
        RunScopeChange::Open(record) => (&record.scope_ref, record.scope_epoch),
        RunScopeChange::End(end) => (&end.scope_ref, end.scope_epoch),
    };
    let ended = match reply {
        Err(error) => error.code() == Some(EPOCH_ENDED),
        Ok(reply) => {
            reply.generation == generation
                && reply.results.iter().any(|result| {
                    result.scope_ref == *reference
                        && result.scope_epoch == epoch
                        && result.outcome == ScopeRecordOutcome::Refused
                        && result.code.as_deref() == Some(EPOCH_ENDED)
                })
        }
    };
    ended.then(|| ScopeEnd::new(reference.clone(), epoch))
}

/// A delta can extend the baseline only when its reply accounts for exactly
/// the requested open or end. Extra ended records require a full reconciliation.
fn apply_fully_confirmed(change: &RunScopeChange, reply: &AcceptedApply) -> bool {
    match change {
        RunScopeChange::Open(record) => {
            reply.ended.is_empty()
                && reply.end_results.is_empty()
                && reply.results.len() == 1
                && reply.results[0].scope_ref == record.scope_ref
                && reply.results[0].scope_epoch == record.scope_epoch
                && reply.results[0].outcome != ScopeRecordOutcome::Refused
        }
        RunScopeChange::End(end) => {
            reply.results.is_empty()
                && reply.end_results.len() == 1
                && reply.end_results[0].scope_ref == end.scope_ref
                && reply.end_results[0].scope_epoch == end.scope_epoch
                && match reply.end_results[0].outcome {
                    ScopeEndOutcome::Ended => reply.ended.iter().all(|ended| {
                        ended.scope_ref == end.scope_ref && ended.scope_epoch == end.scope_epoch
                    }),
                    ScopeEndOutcome::NotLive => reply.ended.is_empty(),
                }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use subc_protocol::scope::{ScopeEndResult, ScopeParent};

    fn opened(
        generation: u64,
        record: &ScopeRecord,
        code: Option<&str>,
    ) -> Result<AcceptedApply, ScopeCallError> {
        Ok(AcceptedApply {
            generation,
            results: vec![result(record, code)],
            end_results: Vec::new(),
            ended: Vec::new(),
        })
    }

    fn result(record: &ScopeRecord, code: Option<&str>) -> ScopeRecordResult {
        ScopeRecordResult {
            scope_ref: record.scope_ref.clone(),
            scope_epoch: record.scope_epoch,
            outcome: if code.is_some() {
                ScopeRecordOutcome::Refused
            } else {
                ScopeRecordOutcome::Created
            },
            code: code.map(str::to_owned),
            message: None,
            version: None,
            parent_state: None,
        }
    }

    fn child(reference: &str, parent: &ScopeRecord) -> ScopeRecord {
        ScopeRecord::new(reference, 3, ScopeKind::Worker).with_parent(Some(ScopeParent::new(
            super::super::reserved("owner"),
            parent.scope_ref.clone(),
            parent.scope_epoch,
        )))
    }

    #[test]
    fn partial_sync_keeps_complete_held_records_but_drops_ended_workers() {
        let image = ResumeImage::default();
        let (synced, view) = watch::channel(SyncedView::default());
        let head = ScopeRecord::new("head", 1, ScopeKind::Head);
        let worker = child("held", &head).with_expires_at_ms(Some(25));
        let ended = child("ended", &head);
        let refused = ScopeRecord::new("refused", 1, ScopeKind::Head);
        let initial = [head.clone(), worker.clone(), ended, refused.clone()];
        image.begin_sync(1).publish(
            &initial,
            &initial
                .iter()
                .map(|record| result(record, None))
                .collect::<Vec<_>>(),
            &synced,
        );

        let replacement = ScopeRecord::new("head", 2, ScopeKind::Head);
        let candidate = child("held", &replacement).with_expires_at_ms(Some(50));
        let ended = child("ended", &replacement);
        let applied = ScopeRecord::new("applied", 2, ScopeKind::Head).with_expires_at_ms(Some(60));
        let results = [
            result(&replacement, Some(EPOCH_IN_USE)),
            result(&candidate, Some("parent_mismatch")),
            result(&ended, Some(EPOCH_ENDED)),
            result(&refused, Some("other_refusal")),
            result(&applied, None),
        ];
        image.begin_sync(2).publish(
            &[replacement, candidate, ended, refused, applied.clone()],
            &results,
            &synced,
        );

        assert_eq!(
            image.records().unwrap(),
            HashMap::from([
                ("head".into(), head),
                ("held".into(), worker),
                ("applied".into(), applied),
            ])
        );
        assert_eq!(
            view.borrow().scopes,
            HashMap::from([
                ("head".into(), 1),
                ("held".into(), 3),
                ("applied".into(), 2)
            ])
        );
        assert_eq!(
            view.borrow().refused,
            HashMap::from([
                ("ended".into(), (3, EPOCH_ENDED.into())),
                ("refused".into(), (1, "other_refusal".into())),
            ])
        );
    }

    #[test]
    fn refused_or_uncertain_apply_does_not_replace_confirmed_records_unless_epoch_ended() {
        let image = ResumeImage::default();
        let (synced, _) = watch::channel(SyncedView::default());
        let record = ScopeRecord::new("live", 1, ScopeKind::Ephemeral);
        let live = std::slice::from_ref(&record);
        assert!(image.records().is_none());
        image
            .begin_sync(1)
            .publish(live, &[result(&record, None)], &synced);
        let delayed = image.begin_sync(2);
        let replacement = record.clone().with_expires_at_ms(Some(50));
        let change = RunScopeChange::Open(replacement.clone());
        image.record_apply(3, &change, &opened(3, &replacement, Some("other_refusal")));
        image.record_apply(4, &change, &opened(5, &replacement, None));
        image.record_apply(5, &change, &Err(ScopeCallError::ConnectionClosed));
        assert_eq!(
            image.records().unwrap(),
            HashMap::from([("live".into(), record.clone())])
        );

        image.record_apply(6, &change, &opened(6, &replacement, Some(EPOCH_ENDED)));
        assert!(image.records().unwrap().is_empty());
        delayed.publish(live, &[result(&record, None)], &synced);
        assert!(
            image.records().unwrap().is_empty(),
            "the newer refusal must not be undone by the delayed sync"
        );
        image.record_apply(1, &change, &opened(1, &replacement, None));
        assert!(
            image.records().unwrap().is_empty(),
            "applies older than the full sync are ignored"
        );
    }

    #[test]
    fn open_end_churn_keeps_only_the_live_set_and_deltas_needed_by_in_flight_syncs() {
        let image = ResumeImage::default();
        let (synced, _) = watch::channel(SyncedView::default());
        let head = ScopeRecord::new("head", 1, ScopeKind::Head);
        let mut generation = 1;
        let full = |generation| image.begin_sync(generation);
        let base = std::slice::from_ref(&head);
        let results = [result(&head, None)];
        full(generation).publish(base, &results, &synced);
        for batch in 0..20 {
            generation += 1;
            let pending = (batch % 2 == 0).then(|| full(generation));
            for index in 0..100 {
                let record =
                    ScopeRecord::new(format!("run:{batch}:{index}"), 1, ScopeKind::Ephemeral);
                let expected_deltas = if pending.is_some() { index * 2 } else { 0 };
                generation += 1;
                assert!(image.record_apply(
                    generation,
                    &RunScopeChange::Open(record.clone()),
                    &opened(generation, &record, None)
                ));
                {
                    let state = image.0.lock().unwrap();
                    assert_eq!(state.current.len(), 2);
                    assert_eq!(
                        state.deltas.len(),
                        expected_deltas + usize::from(pending.is_some())
                    );
                }
                generation += 1;
                let end = ScopeEnd::new(record.scope_ref, 1);
                assert!(image.record_apply(
                    generation,
                    &RunScopeChange::End(end.clone()),
                    &Ok(AcceptedApply {
                        generation,
                        end_results: vec![ScopeEndResult::new(
                            end.scope_ref,
                            1,
                            ScopeEndOutcome::Ended
                        )],
                        results: Vec::new(),
                        ended: Vec::new(),
                    })
                ));
                let state = image.0.lock().unwrap();
                assert_eq!(state.current.len(), 1);
                assert_eq!(
                    state.deltas.len(),
                    expected_deltas + 2 * usize::from(pending.is_some())
                );
            }
            if let Some(pending) = pending {
                if batch % 4 == 0 {
                    pending.publish(base, &results, &synced);
                }
                drop(pending);
            } else {
                generation += 1;
                full(generation).publish(base, &results, &synced);
            }
            let state = image.0.lock().unwrap();
            assert_eq!(state.full_records.len(), 1);
            assert_eq!(state.current.len(), 1);
            assert!(state.deltas.is_empty());
            assert!(state.pending_syncs.is_empty());
        }
    }

    #[test]
    fn an_older_full_reply_cannot_overwrite_a_newer_full_image() {
        let image = ResumeImage::default();
        let (synced, view) = watch::channel(SyncedView::default());
        let first = image.begin_sync(1);
        let old = ScopeRecord::new("head", 1, ScopeKind::Head);
        image.begin_sync(2).publish(&[], &[], &synced);
        first.publish(std::slice::from_ref(&old), &[result(&old, None)], &synced);
        assert_eq!(image.records(), Some(HashMap::new()));
        assert!(view.borrow().scopes.is_empty());
    }
}
