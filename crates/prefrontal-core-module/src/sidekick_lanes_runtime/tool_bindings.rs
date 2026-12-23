use super::*;

pub(super) struct ReaderRoot {
    pub(super) path: PathBuf,
    pub(super) launch_granted: bool,
}

impl From<PathBuf> for ReaderRoot {
    fn from(path: PathBuf) -> Self {
        Self {
            path,
            launch_granted: false,
        }
    }
}

#[derive(Default)]
struct OpenBindings {
    sessions: Vec<String>,
    launch_granted_tasks: HashSet<usize>,
}

/// The call's stop guard revokes tool access even when a session's handler is
/// still awaiting remote cancellation and has not dropped its session yet.
pub(super) struct CallToolBindings {
    default_map_tokens: u64,
    registry: Arc<SidekickToolRegistry>,
    open: Mutex<Option<OpenBindings>>,
}

impl CallToolBindings {
    pub(super) fn new(registry: Arc<SidekickToolRegistry>, default_map_tokens: u64) -> Self {
        Self {
            registry,
            default_map_tokens,
            open: Mutex::new(Some(OpenBindings::default())),
        }
    }

    /// Mark tasks admitted through a launch grant so their retried readers keep the same limits.
    pub(super) fn record_launch_grant(&self, task: usize) {
        if let Some(open) = self.open.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            open.launch_granted_tasks.insert(task);
        }
    }

    pub(super) fn bind(
        &self,
        session: String,
        root: PathBuf,
        attempt: Option<Arc<Attempt>>,
        lane: Lane,
        request_id: String,
        task: usize,
    ) -> Result<(ToolBinding, Arc<SessionTools>), StageError> {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        let open = open.as_mut().ok_or_else(cancelled_error)?;
        // Serialize admission with revocation so a session that finishes opening
        // after the call stops cannot register fresh tool access.
        let binding = self.registry.bind(
            session.clone(),
            ReaderRoot {
                path: root,
                launch_granted: open.launch_granted_tasks.contains(&task),
            },
            attempt,
            lane,
            request_id,
            task,
            self.default_map_tokens,
        );
        open.sessions.push(session);
        Ok(binding)
    }

    pub(super) fn close(&self) {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(open) = open else { return };
        let mut registered = self
            .registry
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for session in open.sessions {
            registered.remove(&session);
        }
    }
}

impl Drop for CallToolBindings {
    fn drop(&mut self) {
        self.close();
    }
}
