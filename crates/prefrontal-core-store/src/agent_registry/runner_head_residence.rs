use super::*;

/// What [`AlfonsoCoreStore::name_runner_session_in_residence_tx`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionResidence {
    /// The residence now names the session, at the next epoch.
    Written,
    /// The residence already named this session on this harness.
    AlreadyNamed,
    /// The residence is on another harness or names another session, and the
    /// caller asked to leave such a residence alone.
    LeftAlone,
    /// No runner hosts sessions of this harness, so nothing was written.
    NoRunnerAddress,
}

impl AlfonsoCoreStore {
    /// Point a head's residence at the runner session its binding names, the
    /// way `runner_head.start` does before it adopts: the binding's harness, the
    /// address that `runner_address` builds, the next epoch, state live. Apps
    /// find a head's chat through its residence, so a head whose residence
    /// names only a folder has no chat to open even when its runner binding
    /// names a session. With `replace_other` false, a residence on another
    /// harness, or one that already names a different session, is left as it is.
    pub(crate) fn name_runner_session_in_residence_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        agent_id: &str,
        runner_module: &str,
        harness: &str,
        session: &str,
        project_root: &str,
        replace_other: bool,
        now: i64,
    ) -> rusqlite::Result<Result<SessionResidence, AgentRegistryError>> {
        let Some(harness) = ResidenceHarness::parse(harness).filter(|harness| {
            matches!(
                harness,
                ResidenceHarness::OpenCode2
                    | ResidenceHarness::ClaudeCode
                    | ResidenceHarness::Antigravity
                    | ResidenceHarness::Broca
                    | ResidenceHarness::Pi
            )
        }) else {
            return Ok(Ok(SessionResidence::NoRunnerAddress));
        };
        let agent = match live_agent_for_update(tx, agent_id)? {
            Ok(agent) => agent,
            Err(error) => return Ok(Err(error)),
        };
        let current = agent.residence.as_ref();
        let address = current.and_then(|residence| {
            serde_json::from_str::<serde_json::Value>(&residence.address_json).ok()
        });
        let named = address
            .as_ref()
            .and_then(|address| address.get("session").or_else(|| address.get("lineage")))
            .and_then(serde_json::Value::as_str);
        let same_harness = current.is_some_and(|residence| residence.harness == harness);
        if same_harness && named == Some(session) {
            return Ok(Ok(SessionResidence::AlreadyNamed));
        }
        if !replace_other && !(same_harness && named.is_none()) {
            return Ok(Ok(SessionResidence::LeftAlone));
        }
        let local: Option<String> = tx
            .query_row(
                "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let Some(machine_id) =
            local.or_else(|| current.map(|residence| residence.machine_id.clone()))
        else {
            return Ok(Err(AgentRegistryError::LocalMachineIdUnavailable));
        };
        let Ok(address_json) = prefrontal_core::rfc8785::canonical_json(
            &crate::runner_head::switch_harness::runner_address(
                runner_module,
                harness.as_str(),
                session,
                project_root,
            ),
        ) else {
            return Ok(Err(AgentRegistryError::InvalidResidence {
                reason: InvalidResidenceReason::InvalidAddressJson,
            }));
        };
        let destination = AgentResidence {
            machine_id,
            harness,
            address_json,
            epoch: current.map_or(0, |residence| residence.epoch + 1),
            state: ResidenceState::Live,
        };
        if let Err(error) = validate_residence(&destination) {
            return Ok(Err(error));
        }
        Ok(self
            .set_runner_head_residence_tx(tx, agent_id, current, &destination, now, false, false)?
            .map(|()| SessionResidence::Written))
    }

    pub(super) fn set_runner_head_residence_inner(
        &self,
        agent_id: &str,
        expected: Option<&AgentResidence>,
        destination: &AgentResidence,
        now: i64,
        require_move_hold: bool,
    ) -> Result<(), AgentRegistryError> {
        validate_residence(destination)?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let result = self.set_runner_head_residence_tx(
                &tx,
                agent_id,
                expected,
                destination,
                now,
                require_move_hold,
                false,
            )?;
            if result.is_ok() {
                if let Some(expected) = expected {
                    crate::consult::head_session::follow_head_residence(
                        &tx,
                        agent_id,
                        &expected.address_json,
                        destination.harness.as_str(),
                        &destination.address_json,
                    )?;
                }
                tx.commit_at(now)?;
            }
            Ok(result)
        })
        .map_err(storage_error)?
    }

    pub(crate) fn set_runner_head_residence_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        agent_id: &str,
        expected: Option<&AgentResidence>,
        destination: &AgentResidence,
        now: i64,
        require_move_hold: bool,
        preserve_probe_session: bool,
    ) -> rusqlite::Result<Result<(), AgentRegistryError>> {
        let agent = match live_agent_for_update(tx, agent_id)? {
            Ok(agent) => agent,
            Err(error) => return Ok(Err(error)),
        };
        if !agent.role.is_fonso() {
            return Ok(Err(AgentRegistryError::RoleCannotMove { role: agent.role }));
        }
        if agent.residence.as_ref() != expected {
            return Ok(Err(AgentRegistryError::ResidenceChanged));
        }
        if require_move_hold
            && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold'
              AND agent_id=?1 AND (until_ms IS NULL OR until_ms>?2))",
                params![agent_id, now],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Ok(Err(AgentRegistryError::MoveHoldMissing));
        }
        if expected.is_some_and(|residence| residence.state != ResidenceState::Live)
            || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))",
                [agent_id], |row| row.get::<_, bool>(0),
            )?
        {
            return Ok(Err(AgentRegistryError::ResidenceBusy));
        }
        if destination.epoch != expected.map_or(0, |residence| residence.epoch + 1) {
            return Ok(Err(AgentRegistryError::ResidenceChanged));
        }
        crate::inbox::head_catalog::retire_head(tx, agent_id, now)?;
        if !preserve_probe_session && expected.is_some() && tx.query_row("SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1 AND probe=1 UNION ALL SELECT 1 FROM runner_head_probe_retry WHERE agent_id=?1)", [agent_id], |row|row.get::<_,bool>(0))? {
            crate::inbox::retire_probe_session_tx(tx, agent_id, now)?;
            tx.execute("UPDATE runner_head_binding SET adopted_at_ms=NULL,host_started_at_ms=NULL WHERE agent_id=?1",[agent_id])?;
        }
        if self.is_agent_identity_cut() {
            if expected.is_none() {
                agent_identity_replica::first_bind_in_connection(
                    tx,
                    agent_id,
                    destination,
                    None,
                    now,
                )?;
            } else {
                agent_identity_replica::write_residence(tx, agent_id, destination, now)?;
            }
        } else {
            return Err(rusqlite::Error::InvalidQuery);
        }
        crate::head_reader::close_head(tx, agent_id, "head_moved", now)?;
        let old = expected.unwrap_or(destination);
        self.stage_hub_residence(
            tx,
            agent_id,
            old.harness.as_str(),
            &old.address_json,
            destination,
            now,
        )?;
        crate::session_scope::refresh_agent_scope_tx(tx, agent_id, now)?;

        Ok(Ok(()))
    }
}
