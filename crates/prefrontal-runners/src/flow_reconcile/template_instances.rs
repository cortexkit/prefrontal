use super::*;
use crate::basal_core_client::{InstanceEndParams, InstantiateParams};
use crate::flow_package_resolve::instance_lifetime;
use crate::persona::manifest::PersonaFlowInstance;
use prefrontal_core_store::flow_templates::{InstanceEvent, InstanceRecord};
use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;
use std::borrow::Cow;

const RENEW_WITHIN_MS: i64 = 30 * 24 * 60 * 60 * 1000;

fn permanent_refusal(code: &str) -> bool {
    matches!(
        code,
        "agent_unknown" | "lifetime_too_long" | "instance_limit_reached"
    ) || code.starts_with("param_")
}

pub fn binding_params(declaration: &PersonaFlowInstance, project: &str) -> BTreeMap<String, Value> {
    declaration
        .params
        .iter()
        .map(|(name, value)| {
            let value = if value.as_str() == Some("$project_id") {
                json!(project)
            } else {
                value.clone()
            };
            (name.clone(), value)
        })
        .collect()
}

impl FlowReconciler {
    pub(super) async fn check_template_approvals(
        self: &Arc<Self>,
        now: i64,
    ) -> Result<(), ErrorBody> {
        for check in self.basal.persona_package_checks_due(now) {
            let status = match self.basal.persona_template_install_status(&check).await {
                Ok(status) => status,
                Err(failure) => {
                    tracing::warn!(package = %check.package, version = check.version, %failure, "could not read the approval state of a pending template version; trying again at the next hourly check");
                    continue;
                }
            };
            let version = i64::try_from(check.version).map_err(error)?;
            match status.state.as_str() {
                "pending" => {}
                "active" | "held" => {
                    check.settle(false, || {
                        self.note_changed_versions([(check.package.clone(), version)]);
                        Ok::<_, ErrorBody>(())
                    })?;
                }
                "declined" | "expired" | "revoked" | "unknown" => {
                    check.settle(true, || {
                        self.store
                            .record_persona_flow_version_refusal(
                                &check.package,
                                version,
                                &status.state,
                            )
                            .map_err(error)
                    })?;
                }
                state => {
                    tracing::warn!(package = %check.package, version = check.version, state, code_hash = ?status.code_hash, "Basal answered an approval state prefrontal does not know for a pending template version; still waiting");
                }
            }
        }
        Ok(())
    }

    pub fn template_work_due(&self, now: i64) -> Result<bool, ErrorBody> {
        Ok(self.persona_template_work_due(now)? || self.superseded_template_work_due(now)?)
    }

    pub(super) fn persona_template_work_due(&self, now: i64) -> Result<bool, ErrorBody> {
        if self.basal.persona_package_status_due(now) || self.basal.supersede_probes.due(now) {
            return Ok(true);
        }
        self.store
            .persona_flow_bindings_due(now.saturating_add(RENEW_WITHIN_MS))
            .map_err(error)
    }

    pub(super) async fn reconcile_template_instances(
        &self,
        agent: &str,
        target: Option<&PersonaActivationTarget>,
        references: &[ResolvedPackageReference],
        now: i64,
        basal_owns_approvals: bool,
    ) -> Result<(), ErrorBody> {
        let project = target.and_then(|t| t.project_id.as_deref());
        let desired: BTreeMap<_, _> = references
            .iter()
            .filter_map(|r| {
                let declaration = r.reference.instance.as_ref()?;
                let project = project?;
                Some((
                    r.catalog_template
                        .as_ref()
                        .map_or(r.reference.package.as_str(), |catalog| {
                            catalog.package.as_str()
                        }),
                    (r, project, binding_params(declaration, project)),
                ))
            })
            .collect();
        // Keep the legacy binding until the catalog copy is confirmed. Both
        // identities can be stored, so a failed end has a durable retry path.
        let moving: BTreeSet<_> = desired
            .iter()
            .filter_map(|(&package, (r, _, _))| {
                (package != r.reference.package).then_some(r.reference.package.as_str())
            })
            .collect();
        let mut previous = BTreeMap::new();
        let mut package_failure = None;
        for row in self.store.persona_flow_bindings(agent).map_err(error)? {
            if moving.contains(row.package.as_str())
                || desired
                    .get(row.package.as_str())
                    .is_some_and(|(_, _, params)| *params == row.params)
            {
                previous.insert(row.package.clone(), row);
                continue;
            }
            if let Err(failure) = self.end_template_instance(agent, &row, now).await {
                // Keep the old binding until its end is acknowledged. Other packages may still converge.
                package_failure.get_or_insert(failure);
                previous.insert(row.package.clone(), row);
            }
        }
        for (package, (r, project, params)) in desired {
            let old = previous.remove(package);
            let moving_from = r
                .catalog_template
                .as_ref()
                .and_then(|_| previous.remove(r.reference.package.as_str()));
            if let Some(row) = &old {
                if row.params != params {
                    continue;
                }
                if row.project_id != project {
                    self.store
                        .update_persona_flow_binding_project(agent, package, project)
                        .map_err(error)?;
                }
            }
            let is_catalog = r.catalog_template.is_some();
            let (version, manifest) = if let Some(catalog) = &r.catalog_template {
                (r.reference.version as i64, Cow::Borrowed(&catalog.manifest))
            } else {
                let Some(registered) = r.registration.as_ref().filter(|row| {
                    !r.conflicted
                        && r.reason.is_none()
                        && (basal_owns_approvals
                            || row.approval_state == PackageApprovalState::Approved)
                        && !row.needs_registration
                }) else {
                    continue;
                };
                let manifest = match serde_json::from_str(&registered.manifest_json) {
                    Ok(manifest) => manifest,
                    Err(failure) => {
                        package_failure.get_or_insert_with(|| error(failure));
                        continue;
                    }
                };
                (registered.version, Cow::Owned(manifest))
            };
            if old.as_ref().is_some_and(|row| {
                (is_catalog || row.version == version)
                    && row.expires_at_ms > now.saturating_add(RENEW_WITHIN_MS)
            }) {
                if let Some(row) = &moving_from {
                    if let Err(failure) = self.end_template_instance(agent, row, now).await {
                        package_failure.get_or_insert(failure);
                    }
                }
                continue;
            }
            if self
                .store
                .persona_flow_binding_refusal(agent, package, version)
                .map_err(error)?
                .is_some()
                || (!is_catalog
                    && self
                        .store
                        .persona_flow_version_refusal(package, version)
                        .map_err(error)?
                        .is_some())
            {
                continue;
            }
            let expires_in = match instance_lifetime(&r.reference, &manifest) {
                Ok(expires_in) => expires_in,
                Err(failure) => {
                    package_failure.get_or_insert_with(|| error(failure));
                    continue;
                }
            };
            let request = InstantiateParams {
                template: package.into(),
                version: r.reference.version,
                params,
                expires_in: expires_in.into(),
                agent_id: agent.into(),
            };
            let result = if is_catalog {
                self.basal
                    .instantiate_catalog_template(&request, package)
                    .await
                    .map(|reply| Some((reply, false)))
            } else {
                self.basal.instantiate_persona_template(&request, now).await
            };
            let (reply, moved) = match result {
                Ok(Some(reply)) => reply,
                Ok(None) => continue,
                Err(BasalCoreError::Refused(refusal)) if permanent_refusal(&refusal.code) => {
                    if self
                        .store
                        .record_persona_flow_binding_refusal(agent, package, version, &refusal.code)
                        .map_err(error)?
                    {
                        tracing::warn!(agent_id = agent, package, version, code = %refusal.code, "basal refused the persona flow instance; not retrying this version for this agent");
                    }
                    continue;
                }
                Err(BasalCoreError::Refused(refusal))
                    if matches!(
                        refusal.code.as_str(),
                        "agent_moving" | "agent_registry_unavailable"
                    ) =>
                {
                    continue
                }
                Err(failure) => {
                    package_failure.get_or_insert_with(|| {
                        error(format!(
                            "creating the persona flow instance failed: {failure}"
                        ))
                    });
                    continue;
                }
            };
            if reply.agent_id != agent
                || (!moved && reply.template != package)
                || (!moved && !is_catalog && reply.version != request.version)
            {
                package_failure.get_or_insert_with(|| error(
                    "basal answered the persona flow instance request with a different agent, template or version",
                ));
                continue;
            }
            let version = i64::try_from(reply.version).map_err(error)?;
            if moved {
                self.store
                    .record_builtin_flow_supersede(package, &reply.template)
                    .map_err(error)?;
            }
            let row = PersonaFlowBinding {
                package: reply.template,
                version,
                project_id: project.into(),
                params: request.params,
                flow_id: reply.flow_id,
                expires_at_ms: reply.expires_at,
                owned: reply.new,
            };
            self.store
                .settle_persona_flow_binding(agent, &row, now)
                .map_err(error)?;
            self.store
                .flow_template_apply_event(
                    InstanceEvent::Created,
                    &InstanceRecord {
                        flow_id: row.flow_id,
                        template: row.package,
                        version,
                        agent_id: agent.into(),
                        expires_at: Some(row.expires_at_ms),
                        seq: 0,
                        next_fire_at_ms: Some(reply.next_fire_at_ms),
                        fire_is_due: reply.fire_is_due,
                        params: Some(json!(reply.params)),
                    },
                    now,
                )
                .map_err(error)?;
            if let Some(row) = moving_from
                .as_ref()
                .or_else(|| if moved { old.as_ref() } else { None })
            {
                if let Err(failure) = self.end_template_instance(agent, row, now).await {
                    package_failure.get_or_insert(failure);
                }
            }
        }
        package_failure.map_or(Ok(()), Err)
    }

    async fn end_template_instance(
        &self,
        agent: &str,
        row: &PersonaFlowBinding,
        now: i64,
    ) -> Result<(), ErrorBody> {
        if row.owned && row.expires_at_ms > now {
            self.end_template_flow(&row.flow_id).await?;
            self.note_superseded_template_end(&row.package, &row.flow_id, now);
        }
        self.store
            .forget_persona_flow_binding(agent, &row.package)
            .map_err(error)
    }

    pub(super) async fn end_template_flow(&self, flow_id: &str) -> Result<(), ErrorBody> {
        let params = InstanceEndParams {
            flow_id: flow_id.into(),
        };
        match self.basal.instance_end(&params).await {
            Ok(reply) if reply.flow_id == flow_id => Ok(()),
            Err(BasalCoreError::Refused(refusal)) if refusal.code == "not_found" => Ok(()),
            Ok(_) => Err(error("basal ended a different flow than requested")),
            Err(failure) => Err(error(format!(
                "ending the flow template instance failed: {failure}"
            ))),
        }
    }
}
