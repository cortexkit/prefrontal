//! Post-commit approval changes. The module installs a nonblocking observer;
//! storage never waits for a daemon or treats a missing notice as a failed write.

use std::sync::Arc;

use rusqlite::params;

use crate::AlfonsoCoreStore;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApprovalActivity {
    FlowApproved {
        flow_id: String,
        version: i64,
        rule: Option<String>,
        scope: Option<(String, u64)>,
        grants: Vec<crate::flow_install::FlowInstallGrant>,
    },
    FlowRemoved {
        flow_id: String,
        version: Option<i64>,
    },
    FlowStateChanged {
        flow_id: String,
        version: Option<i64>,
        enabled: bool,
        scope: Option<(String, u64)>,
    },
    CampaignMinted {
        campaign_id: String,
        title: String,
        slice_count: usize,
        scope: (String, u64),
    },
    CampaignFired {
        campaign_id: String,
        title: String,
        draft: Option<String>,
        scope: (String, u64),
    },
    CampaignClosed {
        campaign_id: String,
        title: String,
        outcome: String,
        scope: (String, u64),
        spend: Vec<prefrontal_core::campaign::spend::SpendGroup>,
    },
    PackageApproved {
        package: String,
        version: i64,
        manifest_json: String,
    },
    PackagePublished {
        package: String,
        version: i64,
    },
    PackageUpgraded {
        package: String,
        version: i64,
        previous_version: i64,
        agent_id: Option<String>,
    },
    PackageInstalled {
        package: String,
        version: i64,
        agent_id: String,
    },
    PackageDenied {
        package: String,
        version: i64,
    },
    PackageRevoked {
        package: String,
        version: i64,
        manifest_json: String,
    },
    GrantRevoked {
        id: String,
    },
}

pub type ApprovalObserver = Arc<dyn Fn(ApprovalActivity) + Send + Sync>;

impl AlfonsoCoreStore {
    pub fn set_approval_observer(&self, observer: ApprovalObserver) {
        *self
            .approval_observer
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(observer);
    }

    pub fn clear_approval_observer(&self) {
        *self
            .approval_observer
            .write()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Report a catalog package install or upgrade after the instance record reflects the installed version.
    pub fn record_package_instance_change(
        &self,
        package: &str,
        version: i64,
        previous_version: Option<i64>,
        agent_id: &str,
    ) {
        let activity = match previous_version {
            Some(previous_version) if previous_version != version => {
                ApprovalActivity::PackageUpgraded {
                    package: package.to_owned(),
                    version,
                    previous_version,
                    agent_id: Some(agent_id.to_owned()),
                }
            }
            Some(_) => return,
            None => ApprovalActivity::PackageInstalled {
                package: package.to_owned(),
                version,
                agent_id: agent_id.to_owned(),
            },
        };
        self.observe_approval(activity);
    }

    /// Resolve a scope citation for recording activity, not for granting session authority.
    pub fn current_head_activity_scope(&self, session_id: &str) -> Option<(String, u64)> {
        use crate::session_scope::ScopeHarness;
        [
            ScopeHarness::OpenCode,
            ScopeHarness::Pi,
            ScopeHarness::OpenCode2,
            ScopeHarness::ClaudeCode,
        ]
        .into_iter()
        .find_map(|harness| {
            self.session_scope_for_host_session(harness, session_id)
                .ok()
                .flatten()
                .map(|scope| (scope.scope_ref, scope.scope_epoch))
        })
        .or_else(|| self.broca_head_activity_scope(session_id).ok().flatten())
    }

    // Broca does not grant host-session authority. Return only the citation
    // of a live head scope already bound to the session.
    fn broca_head_activity_scope(
        &self,
        session_id: &str,
    ) -> Result<Option<(String, u64)>, crate::CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare_cached(
                "SELECT scope_ref, scope_epoch FROM session_scope
                 WHERE kind = 'head' AND harness = 'broca' AND removed_at IS NULL
                   AND bound_session = 'broca:' || ?1
                 LIMIT 2",
            )?;
            let mut scopes = statement.query_map(params![session_id], |row| {
                Ok((row.get(0)?, row.get::<_, i64>(1)? as u64))
            })?;
            let scope = scopes.next().transpose()?;
            if scopes.next().transpose()?.is_some() {
                return Ok(None);
            }
            Ok(scope)
        })
    }

    pub(crate) fn observe_approval(&self, activity: ApprovalActivity) {
        let observer = self
            .approval_observer
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(observer) = observer {
            observer(activity);
        }
    }
}

/// Grants have composite database keys, not opaque grant IDs. Keep that key
/// unambiguous even when a flow or target name contains punctuation.
pub fn flow_grant_id(grant: &crate::flow_install::FlowInstallGrant) -> String {
    serde_json::to_string(&(
        &grant.flow_id,
        grant.version,
        &grant.grant_kind,
        &grant.agent_id,
        &grant.claim_source_kind,
    ))
    .expect("string tuple serializes")
}
