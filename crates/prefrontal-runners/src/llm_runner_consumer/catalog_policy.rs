//! Caller-side policy for unattended work stopped by a withdrawn runner catalog.
//! The caller owns persistence, admission and dispatch; this module never sends.

mod evidence;
mod file;
mod hold;
mod texts;
mod trust;

pub use evidence::{CatalogBlock, CatalogCause, CatalogProof, CatalogRun, CatalogSend};
pub use file::CatalogTrustFile;
pub use hold::{CatalogHold, CatalogHoldKind, CatalogHoldState};
pub use trust::{CatalogHint, CatalogTrust, CatalogTrustCheck, CatalogTrustReader};

use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogSurface {
    Head,
    Worker,
    Lane,
    Seat,
    Gather,
    Summary,
}

/// Supplied together with the reader, even if a surface's text is not ready.
/// Production uses [`CatalogContinuationTexts::standard`].
pub struct CatalogContinuationTexts {
    pub head: String,
    pub worker: String,
    pub lane: String,
    pub seat: String,
    pub gather: String,
    pub summary: String,
}

/// Share one `Arc` across the callers at composition. Without it, callers
/// use their existing recovery rules and leave persisted catalog holds dormant.
pub struct CatalogPolicy {
    trust: Arc<trust::Coordinator>,
    texts: CatalogContinuationTexts,
}

impl CatalogPolicy {
    pub fn new(reader: Arc<dyn CatalogTrustReader>, texts: CatalogContinuationTexts) -> Self {
        Self::with_clock(reader, texts, super::now_ms)
    }

    pub fn with_clock(
        reader: Arc<dyn CatalogTrustReader>,
        texts: CatalogContinuationTexts,
        clock_ms: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            trust: Arc::new(trust::Coordinator::new(reader, clock_ms)),
            texts,
        }
    }

    /// Whether a refusal or a stopped run may start or renew a hold. Without a
    /// trust record nothing would ever release it, so the caller then treats the
    /// refusal as it does without a policy.
    pub fn takes_holds(&self) -> bool {
        !self.trust.record_is_missing()
    }

    /// The clock holds and trust checks are measured on.
    pub fn now_ms(&self) -> i64 {
        self.trust.now_ms()
    }

    pub fn continuation_text(&self, surface: CatalogSurface) -> Option<&str> {
        let text = match surface {
            CatalogSurface::Head => &self.texts.head,
            CatalogSurface::Worker => &self.texts.worker,
            CatalogSurface::Lane => &self.texts.lane,
            CatalogSurface::Seat => &self.texts.seat,
            CatalogSurface::Gather => &self.texts.gather,
            CatalogSurface::Summary => &self.texts.summary,
        };
        (!text.trim().is_empty()).then_some(text)
    }

    /// Also call this for a persisted release, since the text supplied by
    /// composition can change between the claim and dispatch.
    pub fn can_dispatch(&self, hold: &CatalogHold, surface: CatalogSurface) -> bool {
        hold.state() == CatalogHoldState::Released
            && (hold.kind() == &CatalogHoldKind::Input || self.continuation_text(surface).is_some())
    }

    /// Publish a change hint to callers checking holds. A hint is not a trust answer.
    pub fn hint_changed(&self) {
        self.trust.hint_changed();
    }

    pub fn subscribe_hints(&self) -> tokio::sync::watch::Receiver<Option<CatalogHint>> {
        self.trust.subscribe_hints()
    }

    /// Read once for a batch of waiting holds, outside any write transaction
    /// or owner lock. Recheck each hold in its owning transaction.
    pub async fn check_batch(
        &self,
        holds: &[&CatalogHold],
        hint: Option<CatalogHint>,
    ) -> Option<CatalogTrustCheck> {
        self.trust.check_batch(holds, hint).await
    }

    /// Recheck delivery eligibility in the owning transaction before applying
    /// the answer. Missing continuation text cannot claim a release.
    pub fn apply_check(
        &self,
        hold: &mut CatalogHold,
        check: &CatalogTrustCheck,
        surface: CatalogSurface,
    ) -> bool {
        hold.apply_check(check, self.continuation_text(surface).is_some())
    }
}

#[cfg(test)]
mod tests;
