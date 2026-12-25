//! Runtime declarations physically owned by the attachments domain.
//!
//! These macros expand only at the composition-root boundary, preserving the
//! declarations' private-name resolution without returning domain state.

#[macro_export]
macro_rules! attachments_runtime_methods {
    () => {
/// Persist the host-owned attachment ceiling used by `attachment.begin`.
    fn attachments_runtime_set_config(&self, params: Value) -> Result<Value, ManagerOpError> {
        let config = params.get("attachments").unwrap_or(&params);
        let object = config
            .as_object()
            .ok_or_else(|| ManagerOpError::invalid("attachments config must be an object"))?;
        for key in object.keys() {
            if key != "max_bytes" {
                return Err(ManagerOpError::invalid(format!(
                    "unknown attachments key: {key}"
                )));
            }
        }
        if let Some(max_bytes) = object.get("max_bytes") {
            if max_bytes.as_i64().is_none_or(|value| value <= 0) {
                return Err(ManagerOpError::invalid(
                    "attachments.max_bytes must be a positive integer",
                ));
            }
        }
        self.store
            .save_module_config("attachments", &params.to_string(), now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(json!({ "ok": true }))
    }

fn resolve_harness_session(&self, session_id: &str) -> PinnedHarnessSession {
        if let Some(pinned) = self
            .harness_sessions
            .lock()
            .expect("harness sessions poisoned")
            .get(session_id)
            .cloned()
        {
            return pinned;
        }

        const DEFAULT_RING_ENTRIES: usize = 256;
        let projection = Some(Arc::new(
            SessionProjection::new(DEFAULT_RING_ENTRIES)
                .expect("default projection ring capacity must be positive"),
        ));
        let candidate = PinnedHarnessSession { projection };
        let mut sessions = self
            .harness_sessions
            .lock()
            .expect("harness sessions poisoned");
        let mut created = false;
        let pinned = sessions
            .entry(session_id.to_string())
            .or_insert_with(|| {
                created = true;
                candidate.clone()
            })
            .clone();
        drop(sessions);
        if created {
            self.notify_display_projection_change(session_id);
        }
        pinned
    }

pub fn bootstrap_running_candidacy(&self, session_id: &str) {
        if crate::session_lock!(self.work.candidacy, Candidacy)
            .contains_key(session_id)
        {
            return;
        }
        // The status poll calls this before every read, so it shares the revision-checked
        // worker reading rather than hydrating the task's run document again.
        let Ok(Some(task)) = self.work.worker_reads.by_session(&self.store, session_id) else {
            return;
        };
        if task.task_state.as_deref() != Some("running") {
            return;
        }
        let owner = task.owner_provider_id.clone().unwrap_or_default();
        let started = task.started_at.unwrap_or(task.time_created);
        self.work.working_set.remember(&task);
        self.work.insert_candidacy_if_absent(
            self.work_context().ports,
            session_id.to_string(),
            SessionCandidacy::new(started, owner, task_session_directory(&task)),
        );
    }

fn fold_transcript_activity_state(&self, event: &CanonicalEvent, now: i64) {
        // A working turn is busy whether the runner reports activity or an active status.
        let state = match event {
            CanonicalEvent::SessionActivity { .. }
            | CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Active,
                ..
            } => Some("busy"),
            CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Idle,
                ..
            } => Some("idle"),
            CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Terminal { .. },
                ..
            }
            | CanonicalEvent::SessionDeleted { .. } => None,
            _ => return,
        };
        let mut states = self.core_ctx
            .session_activity_states
            .lock()
            .expect("session activity states poisoned");
        if let Some(state) = state {
            states.insert(event.session_id().to_string(), (state, now));
        } else {
            states.remove(event.session_id());
        }
    }

/// The display projection attached for `session_id`, if any, without creating one.
    /// `session.display_watch` (in the core binary) reads the display ring through it and
    /// awaits `SessionProjection::subscribe_display` for changes.
    pub fn harness_display_projection(&self, session_id: &str) -> Option<Arc<SessionProjection>> {
        self.harness_projection(session_id)
    }

pub fn harness_projection(&self, session_id: &str) -> Option<Arc<SessionProjection>> {
        self.harness_sessions
            .lock()
            .expect("harness sessions poisoned")
            .get(session_id)
            .and_then(|pinned| pinned.projection.as_ref().map(Arc::clone))
    }

pub fn emit_artifact_created(
        &self,
        session_id: &str,
        record: &prefrontal_core_store::ArtifactRecord,
    ) {
        self.emit_artifact_event(session_id, record, true);
    }

pub fn emit_artifact_sealed(
        &self,
        session_id: &str,
        record: &prefrontal_core_store::ArtifactRecord,
    ) {
        self.emit_artifact_event(session_id, record, false);
    }

fn emit_artifact_event(
        &self,
        session_id: &str,
        record: &prefrontal_core_store::ArtifactRecord,
        created: bool,
    ) {
        self.resolve_harness_session(session_id);
        let pointer = ArtifactPointerEvent {
            artifact_id: record.artifact_id.clone(),
            title: record.title.clone(),
            mime: record.mime.clone(),
            byte_count: record.byte_count,
            sealed: record.sealed,
        };
        let event = if created {
            PublicEvent::ArtifactCreated(pointer)
        } else {
            PublicEvent::ArtifactSealed(pointer)
        };
        if let Some(projection) = self.harness_projection(session_id) {
            projection.observe_public_event(event);
        }
    }

fn observe_harness_lineage(&self, session_id: &str, observation: HarnessRunObservation) {
        if let Some(projection) = self.harness_projection(session_id) {
            projection.observe(ProjectionObservation::Lineage(observation));
        }
    }

fn emit_display_chunk(&self, chunk: DisplayChunk) {
        // Display is best-effort: leave projection creation to subscription or
        // lifecycle setup, keeping session initialization off the streaming path.
        if let Some(projection) = self.harness_projection(&chunk.session_id) {
            projection.observe_display(chunk);
        } else {
            tracing::debug!(session_id = %chunk.session_id, "display delta dropped: projection is not in memory");
        }
    }

pub fn flush_display_session(&self, session_id: &str) {
        for chunk in self.core_ctx.display_batcher.drain_session(session_id) {
            self.emit_display_chunk(chunk);
        }
    }

fn end_display_session(&self, session_id: &str) {
        if let Some(projection) = self.harness_projection(session_id) {
            projection.end_display();
        }
    }

fn reset_display_session(&self, session_id: &str) {
        self.core_ctx.display_batcher.discard_session(session_id);
        self.resolve_harness_session(session_id);
        if let Some(projection) = self.harness_projection(session_id) {
            projection.observe_display_gap();
        }
    }

fn reattach_display_session(&self, session_id: &str) {
        self.core_ctx.display_batcher.discard_session(session_id);
        self.resolve_harness_session(session_id);
        if let Some(projection) = self.harness_projection(session_id) {
            projection.reattach_display();
        }
    }

pub fn ingest_llm_runner_display(self: &Arc<Self>, session_id: &str, event: LlmRunnerDisplayEvent) {
        match event {
            LlmRunnerDisplayEvent::Delta {
                message_id,
                delta_text,
                part_type,
            } => self.ingest_display_delta(DisplayDeltaIngress {
                session_id: session_id.to_string(),
                message_id,
                delta_text,
                part_type,
                flush: false,
            }),
            LlmRunnerDisplayEvent::Gap => self.reset_display_session(session_id),
            LlmRunnerDisplayEvent::Reset => self.reattach_display_session(session_id),
        }
    }

pub fn ingest_display_delta(self: &Arc<Self>, delta: DisplayDeltaIngress) {
        let flush = delta.flush;
        let session_id = delta.session_id.clone();
        let pushed = self.core_ctx.display_batcher.push(delta);
        for chunk in pushed.flushed {
            self.emit_display_chunk(chunk);
        }
        if flush {
            self.flush_display_session(&session_id);
            return;
        }
        let Some(timer) = pushed.timer else {
            return;
        };
        let runtime = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            if let Some(chunk) = runtime.core_ctx.display_batcher.take_if_current(&timer) {
                runtime.emit_display_chunk(chunk);
            }
        });
    }

fn attachments_runtime_observe_harness_canonical(&self, event: &CanonicalEvent) {
        let (session_id, observation) = match event {
            CanonicalEvent::SessionActivity { session_id } => (
                session_id.as_str(),
                Some(ProjectionObservation::Status(CanonicalStatus::Active)),
            ),
            CanonicalEvent::SessionStatus { session_id, status } => (
                session_id.as_str(),
                Some(ProjectionObservation::Status(*status)),
            ),
            CanonicalEvent::TurnEnded {
                session_id,
                stop_reason,
            } => (
                session_id.as_str(),
                Some(ProjectionObservation::TurnEnded {
                    stop_reason: *stop_reason,
                }),
            ),
            CanonicalEvent::SessionCompacted { session_id } => (
                session_id.as_str(),
                Some(ProjectionObservation::SessionCompacted),
            ),
            CanonicalEvent::SessionError {
                session_id,
                name,
                message,
            } => (
                session_id.as_str(),
                Some(ProjectionObservation::SessionError {
                    name: name.clone(),
                    message: message.clone(),
                }),
            ),
            CanonicalEvent::SessionDeleted { session_id } => (
                session_id.as_str(),
                Some(ProjectionObservation::Status(CanonicalStatus::Terminal {
                    kind: TerminalKind::Deleted,
                })),
            ),
            CanonicalEvent::ToolCall { session_id, .. }
            | CanonicalEvent::TodoUpdated { session_id } => (session_id.as_str(), None),
        };
        if let (Some(projection), Some(observation)) =
            (self.harness_projection(session_id), observation)
        {
            projection.observe(observation);
        }
    }

pub fn attachments_runtime_prepare_harness_subscription(&self, params: &Value) -> Result<String, ManagerOpError> {
        let session_id =
            crate::harness_controls::session_id(params).map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        self.resolve_harness_session(session_id);
        Ok(session_id.to_string())
    }

    /// Preserve the historical display samples without exposing their polling route.
    #[cfg(test)]
    fn validate_display_read_keys(
        object: &serde_json::Map<String, Value>,
    ) -> Result<(), ManagerOpError> {
        const AMBIENT_CALLER_KEYS: [&str; 3] = ["harness", "sessionId", "callerDirectory"];
        for key in object.keys() {
            if key != "session" && key != "sinceSeq" && !AMBIENT_CALLER_KEYS.contains(&key.as_str())
            {
                return Err(ManagerOpError::invalid(format!(
                    "session.display_read has unknown parameter '{key}'"
                )));
            }
        }
        Ok(())
    }

/// Poll the display-only ring without creating a session projection or consuming frames.
    /// A missing projection remains distinct from a projection that has not emitted display yet.
    #[cfg(test)]
    fn attachments_runtime_session_display_read(&self, params: Value) -> Result<Value, ManagerOpError> {
        let object = params.as_object().ok_or_else(|| {
            ManagerOpError::invalid("session.display_read params must be an object")
        })?;
        Self::validate_display_read_keys(object)?;
        let session_id = object
            .get("session")
            .and_then(Value::as_str)
            .filter(|session_id| !session_id.is_empty())
            .ok_or_else(|| {
                ManagerOpError::invalid("session.display_read requires non-empty string 'session'")
            })?;
        let since_seq = match object.get("sinceSeq") {
            None => None,
            Some(value) => Some(value.as_u64().ok_or_else(|| {
                ManagerOpError::invalid(
                    "session.display_read sinceSeq must be an unsigned integer when present, not null",
                )
            })?),
        };
        let reply = match self.harness_projection(session_id) {
            Some(projection) => projection.display_read(since_seq),
            None => crate::harness_display::DisplayReadReply::Absent {
                absent: crate::harness_display::DisplayReadAbsent::NoRingAttached,
            },
        };
        serde_json::to_value(reply)
            .map_err(|error| ManagerOpError::invalid(format!("encode display read reply: {error}")))
    }
    };
}

#[macro_export]
macro_rules! attachments_runtime_items {
    () => {
        pub use $crate::attachments::PinnedHarnessSession;

        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum HarnessIngressSource {
            LlmRunner,
        }
    };
}

pub use crate::attachments_runtime_items;
pub use crate::attachments_runtime_methods;
