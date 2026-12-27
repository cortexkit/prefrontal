use std::time::Duration;

use prefrontal_core_store::hire_request::{
    validate_catalog_hire_selections, CatalogHireSelections, HirePlacement,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::agent_identity_relay::{IdentityRelay, RelayFailure};

use super::persona::Package;

mod review;
use review::{IncompleteEntry, Requester, V2Review};

/// Entorhinal downloads the persona and everything it brings before it answers,
/// and gives up by itself after a minute. On a computer without the packages, or
/// with a slow line, that takes many seconds.
const PREPARE_TIMEOUT: Duration = Duration::from_secs(65);

/// How long to wait for a fresh list of the installed packages. The list is
/// read again only after the installation of the one before it.
pub const INSTALL_WAIT: Duration = Duration::from_millis(crate::catalog_install::RELAY_TIMEOUT_MS);

/// The same for a person who hires in the app. On a new computer the first hire
/// often comes while unrelated packages are still being installed, and the
/// person would have to try again.
pub const PERSON_INSTALL_WAIT: Duration = Duration::from_secs(30);

pub const WORKSPACE_PERSONA_NOT_INSTALLED: &str = "workspace_head_persona_not_installed";

#[derive(Debug)]
struct ReviewSubject {
    name: String,
    version: String,
    kind: String,
}

#[derive(Debug)]
pub struct Review {
    state: String,
    subject: ReviewSubject,
    complete: bool,
    /// Entorhinal's reasons the review is not complete; empty when it is.
    incomplete: Vec<IncompleteEntry>,
    requested_by: Option<Requester>,
    pub review_id: String,
    pub review_digest: String,
    pub agent_id: String,
    pub sections: String,
    pub subject_label: String,
    pub picks: Option<Value>,
    snapshot: ReviewSnapshot,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
struct ReviewSnapshot {
    packages: Value,
    sections: Value,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PreparedPersona {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Already {
    already: bool,
    pub agent_id: String,
    pub persona: PreparedPersona,
}

#[derive(Debug)]
pub enum Prepared {
    Review(Review),
    Already(Already),
}

impl Prepared {
    pub fn version(&self) -> &str {
        match self {
            Self::Review(review) => review.version(),
            Self::Already(already) => &already.persona.version,
        }
    }
}

impl Already {
    pub fn frozen(&self) -> Value {
        json!({"already": true, "agent_id": self.agent_id, "persona": self.persona})
    }

    pub(super) fn bind_create(&self, create: &mut Value) {
        create["agent_id"] = json!(self.agent_id);
        create["install"] = json!({"persona": self.persona});
    }
}

#[derive(Deserialize)]
pub(super) struct ApprovedReview {
    agent_id: String,
    review_digest: String,
    snapshot: Option<ReviewSnapshot>,
    picks: Option<Value>,
    selections: Option<CatalogHireSelections>,
}

#[derive(Deserialize)]
pub(super) struct Installed {
    pub state: String,
    pub package: String,
    pub version: String,
}

impl Review {
    pub fn package(&self) -> &str {
        &self.subject.name
    }

    pub fn version(&self) -> &str {
        &self.subject.version
    }

    pub fn packages(&self) -> impl Iterator<Item = &Value> {
        self.snapshot.packages.as_array().into_iter().flatten()
    }

    pub fn frozen(&self) -> Value {
        let mut frozen = json!({"agent_id":self.agent_id,"review_digest":self.review_digest});
        frozen["snapshot"] = json!(self.snapshot);
        if let Some(picks) = &self.picks {
            frozen["picks"] = picks.clone();
        }
        frozen
    }

    pub(super) fn bind_app_create(&self, create: &mut Value) {
        create["agent_id"] = json!(self.agent_id);
        create["install"] = json!({
            "review_id": self.review_id, "review_digest": self.review_digest,
        });
    }
}

pub fn checked_persona_missing() -> ErrorBody {
    ErrorBody::new(
        "hire_catalog_configuration_not_supported",
        "What this persona offers can't be read before it's installed. Propose the hire without changes; its configuration can change after it starts.",
    )
}

pub fn configuration_refused(code: &'static str) -> ErrorBody {
    ErrorBody::new(
        code,
        "The catalog persona doesn't offer this configuration change. Hire it without the change, or choose only what the persona offers.",
    )
}

pub async fn fresh_install(
    catalog: Option<&crate::catalog_consumer::CatalogConsumer>,
    wait: Duration,
) -> Result<std::sync::Arc<crate::catalog_install::InstallTarget>, ErrorBody> {
    let pending = |code| {
        ErrorBody::new(
            code,
            "The catalog install list is still loading. Try the hire again in a few seconds.",
        )
    };
    catalog
        .ok_or_else(|| pending("catalog_read_pending".into()))?
        .fresh_hire_install_read(wait)
        .await
        .map_err(|error| pending(error.code))
}

pub fn workspace_persona<'a>(
    target: &'a crate::catalog_install::InstallTarget,
    package: &Package,
) -> Result<&'a crate::catalog_generation::CatalogPin, ErrorBody> {
    use crate::catalog_generation::PackageKind;

    let not_installed = || {
        ErrorBody::new(
            WORKSPACE_PERSONA_NOT_INSTALLED,
            "This persona isn't installed on this computer. Install it from the Catalog first, then hire the workspace head.",
        )
    };
    if !target.locked.iter().any(|pin| pin.name == package.package) {
        return Err(not_installed());
    }
    let pin = target
        .selected()
        .and_then(|generation| {
            generation.closure.iter().find(|pin| {
                pin.name == package.package
                    && pin.kind == PackageKind::Persona
                    && pin.root
                    && target.locked_pin(pin)
            })
        })
        .ok_or_else(|| {
            ErrorBody::new(
                "persona_not_ready",
                "The installed persona is not ready yet. Try the hire again once it is ready.",
            )
        })?;
    if package
        .version
        .as_ref()
        .is_some_and(|version| version != &pin.version)
    {
        return Err(not_installed());
    }
    Ok(pin)
}

pub async fn prepare(
    relay: &dyn IdentityRelay,
    package: &Package,
    placement: &HirePlacement,
    request_key: &str,
    proposer: &str,
) -> Result<Prepared, ErrorBody> {
    if package.version.is_some() {
        return prepare_inner(relay, package, placement, request_key, Some(proposer), None).await;
    }
    // The digest includes the version selector, not just the resolved version.
    // Resolve an unpinned request first, then show a review with the exact pin
    // that approval will use.
    let resolve_key = format!("{request_key}:resolve");
    let resolved = prepare_inner(
        relay,
        package,
        placement,
        &resolve_key,
        Some(proposer),
        None,
    )
    .await?;
    let Prepared::Review(review) = resolved else {
        return Ok(resolved);
    };
    let pinned = Package {
        package: package.package.clone(),
        version: Some(review.version().into()),
    };
    prepare_inner(
        relay,
        &pinned,
        placement,
        request_key,
        Some(proposer),
        Some(&review.agent_id),
    )
    .await
}

pub(super) async fn prepare_app(
    relay: &dyn IdentityRelay,
    package: &Package,
    placement: &HirePlacement,
    request_key: &str,
) -> Result<Prepared, ErrorBody> {
    prepare_inner(relay, package, placement, request_key, None, None).await
}

/// Lets the creation of an imported Fonso install its persona, exactly as the
/// person's own hire does. A persona that is installed already is only named.
pub(crate) async fn bind_import_create(
    relay: &dyn IdentityRelay,
    persona: &str,
    placement: &HirePlacement,
    request_key: &str,
    create: &mut Value,
) -> Result<(), ErrorBody> {
    let package = Package {
        package: persona.into(),
        version: None,
    };
    match prepare_app(relay, &package, placement, request_key).await? {
        Prepared::Already(already) => already.bind_create(create),
        Prepared::Review(review) if review.picks.is_some() => {
            return Err(ErrorBody::new(
                "hire_catalog_pick_required",
                "This persona's install asks the person to choose options, and an import can't carry the choices.",
            ));
        }
        Prepared::Review(review) => review.bind_app_create(create),
    }
    Ok(())
}

async fn prepare_inner(
    relay: &dyn IdentityRelay,
    package: &Package,
    placement: &HirePlacement,
    request_key: &str,
    proposer: Option<&str>,
    agent_id: Option<&str>,
) -> Result<Prepared, ErrorBody> {
    let mut params = json!({"package":package.package,"request_key":request_key,"review":"v2"});
    match placement {
        HirePlacement::Head(id) | HirePlacement::Hiree(id) => params["project_id"] = json!(id),
        HirePlacement::WorkspaceHead(id) => params["workspace_id"] = json!(id),
    }
    let requester = proposer.map(Requester::agent);
    if let Some(requester) = &requester {
        params["requested_by"] = json!(requester);
    }
    if let Some(version) = &package.version {
        params["version"] = json!(version);
    }
    if let Some(id) = agent_id {
        params["agent_id"] = json!(id);
    }
    let result = tokio::time::timeout(
        PREPARE_TIMEOUT,
        relay.call_within("catalog.hire_prepare", params, PREPARE_TIMEOUT),
    )
    .await;
    // The caller can only say "not yet". Every reason for it is named here.
    let unprepared = |reason: &str| {
        tracing::warn!(package = %package.package, reason, "the catalog could not prepare a hire");
        prepare_pending()
    };
    let value = match result {
        Ok(Ok(value)) => value,
        Ok(Err(RelayFailure::Refused(error) | RelayFailure::VerifiedEntorhinalRefusal(error))) => {
            // The detail names the module that refused, and nobody else logs it.
            tracing::warn!(package = %package.package, code = %error.code, detail = ?error.detail, "the catalog refused to prepare a hire");
            return Err(refusal(&error.code, error.detail)
                .unwrap_or_else(|| unprepared(&format!("{}: {}", error.code, error.message))));
        }
        Ok(Err(RelayFailure::NotSent(reason) | RelayFailure::OutcomeUnknown(reason))) => {
            return Err(unprepared(&reason));
        }
        Err(_) => return Err(unprepared("no answer in time")),
    };
    if value.get("already").is_some() {
        let already: Already = serde_json::from_value(value).map_err(|_| prepare_pending())?;
        if !already.already
            || already.persona.name != package.package
            || already.persona.version.is_empty()
            || package
                .version
                .as_ref()
                .is_some_and(|version| version != &already.persona.version)
            || already.agent_id.is_empty()
            || agent_id.is_some_and(|id| id != already.agent_id)
        {
            return Err(prepare_pending());
        }
        return Ok(Prepared::Already(already));
    }
    let snapshot = ReviewSnapshot {
        packages: value["packages"].clone(),
        sections: value["sections"].clone(),
    };
    let review = serde_json::from_value::<V2Review>(value)
        .map(|wire| wire.into_review(snapshot))
        .map_err(|error| {
            // The caller can only say "not yet", and a retry gets the same
            // review. This line is the one place that names what was wrong.
            tracing::warn!(package = %package.package, %error, "could not read the catalog's install review for a hire");
            prepare_pending()
        })?;
    if review.state != "review"
        || review.subject.name != package.package
        || review.subject.version.is_empty()
        || package
            .version
            .as_ref()
            .is_some_and(|version| version != review.version())
        || review.review_digest.is_empty()
        || review.review_id.is_empty()
        || review.agent_id.is_empty()
        || review.requested_by != requester
        || agent_id.is_some_and(|id| id != review.agent_id)
    {
        return Err(prepare_pending());
    }
    if review.subject.kind != "persona" {
        return Err(refusal("kind_not_allowed", None).expect("known root refusal"));
    }
    if !review.complete {
        // Pass Entorhinal's list on in the same `detail.incomplete` shape its
        // own apply refusal uses, so the reader sees which packages failed.
        // Older Entorhinal replies carry no list, so no detail is added then.
        let detail =
            (!review.incomplete.is_empty()).then(|| json!({ "incomplete": review.incomplete }));
        return Err(refusal("review_incomplete", detail).expect("known review refusal"));
    }
    Ok(Prepared::Review(review))
}

impl ApprovedReview {
    pub(super) async fn prepare_again(
        &self,
        relay: &dyn IdentityRelay,
        package: &Package,
        placement: &HirePlacement,
        approval_key: &str,
        proposer: &str,
    ) -> Result<Review, ErrorBody> {
        if self.snapshot.is_none() {
            return Err(review_content_changed());
        }
        match prepare_inner(
            relay,
            package,
            placement,
            approval_key,
            Some(proposer),
            Some(&self.agent_id),
        )
        .await?
        {
            Prepared::Review(review) => Ok(review),
            Prepared::Already(_) => Err(review_content_changed()),
        }
    }

    pub(super) fn bind_create(
        &self,
        create: &mut Value,
        proposer: &str,
        review: &Review,
    ) -> Result<(), ErrorBody> {
        if self.snapshot.is_none()
            || self.agent_id != review.agent_id
            || review.requested_by.as_ref() != Some(&Requester::agent(proposer))
            || (self.review_digest != review.review_digest
                && (self.snapshot.as_ref() != Some(&review.snapshot) || self.picks != review.picks))
        {
            return Err(review_content_changed());
        }
        if validate_catalog_hire_selections(review.picks.as_ref(), self.selections.as_ref())
            .is_err()
        {
            return Err(refusal("pick_invalid", None).expect("known pick refusal"));
        }
        create["agent_id"] = json!(self.agent_id);
        create["install"] = json!({
            "review_id":review.review_id,
            "review_digest":review.review_digest,
            "requested_by":Requester::agent(proposer),
        });
        if let Some(selections) = &self.selections {
            create["install"]["selections"] = json!(selections);
        }
        Ok(())
    }
}

fn review_content_changed() -> ErrorBody {
    ErrorBody::new("hire_review_content_changed", "The persona's install review changed after the person approved it (its packages, sections or choices differ), so no Fonso was hired. Propose the hire again so the person sees the new review.")
}

pub(crate) fn retryable_upstream(code: &str) -> bool {
    // These are the catalog-hire refusals Entorhinal says can be retried with
    // the same request key. Any other coded refusal is final.
    matches!(
        code,
        "consent_pending"
            | "operator_confirmation_busy"
            | "operator_presence_unavailable"
            | "consumer_unavailable"
            | "review_applying"
            // Another install's choices wait to be applied; this one goes after it.
            | "install_review_pending"
            | "catalog_timeout"
            | "entropy_unavailable"
            | "scope_unmapped"
            | "registry_unknown"
            | "registry_changed"
            | "registry_not_allowlisted"
            | "registry_url_invalid"
            | "registry_redirect_invalid"
            | "registry_redirect_limit"
            | "registry_http_error"
            | "registry_transport"
            | "registry_timeout"
            | "publish_unavailable"
            | "status_key_unavailable"
            | "status_unavailable"
            | "status_sequence_conflict"
            | "feed_after_unavailable"
            | "cortexkit_root_unavailable"
            | "activation_gap"
            | "authority_not_cut_over"
            | "store_from_another_machine"
            | "store_unavailable"
            | "store_error"
            | "storage_error"
            | "identity_log_contended"
            | "identity_log_enabling"
            | "identity_log_stalled"
            | "hub_not_ready"
            | "hub_unavailable"
            | "hub_sql_timeout"
            | "hub_membership_stale"
            | "hub_bucket_reset"
            | "hub_write_superseded"
            | "hub_write_unsettled"
            | "head_moved"
            | "revision_moved"
            | "epoch_key_unavailable"
            | "credential_unavailable"
            | "vault_unavailable"
            | "writer_unknown"
            | "residence_create_episode_closed"
            | "record_invalid"
            | "record_too_large"
            | "payload_too_large"
            | "invalid_params"
            | "invalid_reply"
            | "encode_failed"
            | "consent_lost"
            | "plan_stale"
            | "plan_not_ready"
            | "plan_failed"
            | "invalid_transition"
            | "card_changed"
            | "role_mismatch"
            | "kind_slot_taken"
            | "gone"
    )
}

/// Refusals of `agent.create` that are about installing its persona, not about
/// the identity. No Fonso was created.
pub(crate) fn is_install_refusal(code: &str) -> bool {
    matches!(
        code,
        "agent_id_taken"
            | "review_changed"
            | "review_expired"
            | "review_incomplete"
            | "review_replaced"
            | "review_too_large"
            | "publisher_not_trusted"
            | "publisher_trust_required"
            | "pick_invalid"
            | "consumer_refused"
            | "kind_not_allowed"
    )
}

pub(super) fn refusal(code: &str, detail: Option<Value>) -> Option<ErrorBody> {
    if retryable_upstream(code) {
        return None;
    }
    let message = match code {
        "agent_id_taken" => {
            "That agent id is already in use, so no Fonso was hired. Propose the hire again."
        }
        "review_changed" => "The install review changed after approval, so no Fonso was hired. Propose the hire again so the person approves the new review.",
        "review_expired" => "The install review expired before the hire ran, so no Fonso was hired. Propose the hire again.",
        "review_incomplete" => "The install review didn't cover every package the persona needs, so no Fonso was hired. Propose the hire again.",
        "review_replaced" => "A newer install review replaced the approved one, so no Fonso was hired. Propose the hire again so the person approves the new review.",
        "review_too_large" => "The persona's install review is too large to show, so it can't be approved and no Fonso was hired. Proposing again won't help; tell the person which persona you wanted.",
        "publisher_not_trusted" => {
            "Hires can't install packages from this publisher yet; only CortexKit personas can be hired from the catalog."
        }
        "publisher_trust_required" => {
            "This persona brings skills from a publisher that the person hasn't confirmed yet, so no Fonso was hired. They confirm it by installing the persona on the Catalog page in Alfonso; then propose the hire again."
        }
        "pick_invalid" => {
            "The install choices didn't match the review's options, so no Fonso was hired. Propose the hire again."
        }
        "consumer_refused" => {
            "A module refused to install this persona's packages, so no Fonso was hired."
        }
        "kind_not_allowed" => "That catalog package isn't a persona, so no Fonso was hired. Pick a persona package, or leave the persona out to use the default.",
        _ => "The hire with this persona was refused, so no Fonso was hired.",
    };
    let mut error = ErrorBody::new(code, message);
    error.detail = detail;
    Some(error)
}

pub const PREPARE_PENDING: &str = "hire_catalog_prepare_pending";

fn prepare_pending() -> ErrorBody {
    ErrorBody::new(
        PREPARE_PENDING,
        "The catalog couldn't prepare the install review, so nothing was hired. Propose the hire again.",
    )
}

#[cfg(test)]
#[path = "catalog_vectors_tests.rs"]
mod vectors_tests;
