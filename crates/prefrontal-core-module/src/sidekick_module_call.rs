//! Foreground requests from module-owned sessions have no agent delivery target.

use super::*;
use crate::call_keepalive::Checkpoints;
pub(crate) use crate::call_keepalive::Keepalive;
use crate::sidekick::inflight::module_requests::ModuleRequest;
use crate::sidekick_module_stop::STOPPED_ERROR;
use std::collections::BTreeMap;

#[derive(Clone)]
pub(crate) struct ModuleResearch {
    pub project_id: String,
    pub usage: Arc<Usage>,
    pub default_root: Option<PathBuf>,
    pub request: Option<Arc<ModuleRequest>>,
}

#[derive(Default)]
pub(crate) struct Usage(Mutex<BTreeMap<(String, String), RunUsage>>);

struct RunUsage {
    task: usize,
    rank: u8,
    models: Vec<ModelUsage>,
}

#[derive(Clone)]
struct ModelUsage {
    provider: String,
    model: String,
    counts: [Option<u64>; 4],
    unreported: bool,
}

impl ModelUsage {
    fn read(provider: &str, model: &str, value: &Value) -> Self {
        let count = |snake: &str, camel: &str| {
            value
                .get(snake)
                .or_else(|| value.get(camel))
                .and_then(Value::as_u64)
        };
        let counts = [
            count("input_tokens", "inputTokens"),
            count("cached_input_tokens", "cachedInputTokens"),
            count("cache_write_tokens", "cacheWriteTokens"),
            count("output_tokens", "outputTokens"),
        ];
        Self {
            provider: provider.to_owned(),
            model: model.to_owned(),
            counts,
            unreported: value["unreported_steps"].as_u64().unwrap_or(0) > 0
                || counts.iter().all(Option::is_none),
        }
    }
}

impl Usage {
    pub fn observe(
        &self,
        task: usize,
        (session, run): (&str, &str),
        provider: &str,
        model: &str,
        raw: Option<&Value>,
    ) -> [Option<u64>; 3] {
        let raw = raw.unwrap_or(&Value::Null);
        // The terminal per-model totals already include the run's generation
        // samples. Only use flat totals when the runner gives no breakdown.
        let by_model: Vec<_> = raw["by_model"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                Some(ModelUsage::read(
                    entry["provider"].as_str()?,
                    entry["model"].as_str()?,
                    entry,
                ))
            })
            .collect();
        let observation = if by_model.is_empty() {
            let totals = ModelUsage::read(provider, model, raw);
            RunUsage {
                task,
                rank: u8::from(totals.counts.iter().any(Option::is_some)),
                models: vec![totals],
            }
        } else {
            RunUsage {
                task,
                rank: 2,
                models: by_model,
            }
        };
        let mut runs = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let key = (session.to_owned(), run.to_owned());
        if runs
            .get(&key)
            .is_none_or(|earlier| earlier.rank <= observation.rank)
        {
            runs.insert(key, observation);
        }
        let mut tokens = [None::<u64>; 3];
        for observation in runs.values().filter(|run| run.task == task) {
            for entry in &observation.models {
                for (sum, value) in tokens.iter_mut().zip(entry.counts) {
                    if let Some(value) = value {
                        *sum = Some(sum.unwrap_or(0).saturating_add(value));
                    }
                }
            }
        }
        tokens
    }

    fn block(&self) -> Value {
        let runs = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let mut models = BTreeMap::new();
        for entries in runs.values() {
            let mut seen = std::collections::BTreeSet::new();
            for entry in &entries.models {
                let key = (&entry.provider, &entry.model);
                let (count, sums, unreported) =
                    models.entry(key).or_insert((0, [None::<u64>; 4], false));
                *count += u64::from(seen.insert(key));
                *unreported |= entry.unreported;
                for (sum, value) in sums.iter_mut().zip(entry.counts) {
                    if let Some(value) = value {
                        *sum = Some(sum.unwrap_or(0).saturating_add(value));
                    }
                }
            }
        }
        json!({"models": models.into_iter().map(|((provider, model), (runs, counts, unreported))| {
            json!({"provider":provider,"model":model,"runs":runs,"fresh_input":counts[0],"cache_read":counts[1],"cache_write":counts[2],"output":counts[3],"unreported":unreported})
        }).collect::<Vec<_>>()})
    }
}

struct WorkRecord<'a> {
    store: &'a prefrontal_core_store::AlfonsoCoreStore,
    request: &'a str,
    status: &'static str,
}

impl Drop for WorkRecord<'_> {
    fn drop(&mut self) {
        if let Err(error) =
            self.store
                .finish_agent_sidekick_work(self.request, self.status, crate::clock::now_ms())
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] sidekick request={}: completion record failed: {error}",
                self.request
            );
        }
    }
}

impl ManagerRuntime {
    pub(super) async fn serve_module_sidekick(
        self: &Arc<Self>,
        engine: Arc<dyn SidekickEngine>,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
        keepalive: Option<&dyn Keepalive>,
    ) -> SidekickToolReply {
        let usage = Arc::new(Usage::default());
        let error = |code: &str, text: &str| SidekickToolReply::Error(format!("{code}: {text}"));
        let cancelled = || {
            error(
                "sidekick_cancelled",
                "The call was cancelled, so its tasks were stopped.",
            )
        };
        let work = async {
            let mut pulse = Checkpoints::new(keepalive);
            let SidekickCallerKind::Module {
                module_id,
                project_id,
                placement,
                default_root,
            } = &caller.kind
            else {
                unreachable!()
            };
            let Some(project_id) = project_id else {
                return error(
                    "sidekick_project_required",
                    "This session's scope names no project, so sidekick can't tell which checkouts it may read. Open the session with a project id.",
                );
            };
            if !caller.directory.is_absolute()
                || !caller.directory.is_dir()
                || caller.session.trim().is_empty()
            {
                return error(
                    "sidekick_session_required",
                    "This session has no usable folder. Open it with an absolute workdir that exists.",
                );
            }
            let args = match decode_arguments(arguments, &caller.directory) {
                Ok(args) => args,
                Err(reason) => return SidekickToolReply::Error(reason),
            };
            if args.background {
                return error(
                    "sidekick_module_background_unsupported",
                    "A module session waits for sidekick's answer in the same call. Call it again without `background`.",
                );
            }
            let request_id = mint_request_id(&caller.kind);
            let recorded = serde_json::to_string(&args.tasks).expect("tasks serialize");
            let title = prefrontal_core_store::sidekick_title::sidekick_title(
                args.title.as_deref(),
                Some(&recorded),
            );
            let started_at = crate::clock::now_ms();
            let open = self.sidekick_inflight.module_requests.begin(
                request_id.clone(),
                module_id.clone(),
                caller.session.clone(),
                title.clone(),
                started_at,
                args.tasks.iter().map(|task| task.lane().as_str()),
            );
            let request = open.request.clone();
            let stopped = || SidekickToolReply::Error(STOPPED_ERROR.into());
            let review_inputs = match tokio::select! {
                biased;
                () = request.until_all_stopped() => return stopped(),
                result = pulse.supervise(self.prepare_sidekick_tasks(&caller, &args.tasks)) => result,
            } {
                Ok(Ok(inputs)) => inputs,
                Ok(Err(refusal)) => {
                    drop(open);
                    return if request.has_stopped_task() {
                        stopped()
                    } else {
                        SidekickToolReply::Error(refusal)
                    };
                }
                Err(_) => return cancelled(),
            };
            let gate = self.sidekick_inflight.module_session_gate(&caller.session);
            let _turn = match tokio::select! {
                biased;
                () = request.until_all_stopped() => return stopped(),
                result = pulse.supervise(gate.lock()) => result,
            } {
                Ok(turn) => turn,
                Err(_) => return cancelled(),
            };
            let progress = SidekickProgress::new(&request_id, &caller.session);
            progress.caller_stage("request_start", "");
            let _finished = RequestFinished(progress.clone());
            if let Err(cause) = self.store.record_module_sidekick_request(
                &request_id,
                prefrontal_core_store::agent_details::ModuleSidekickCaller {
                    module_id,
                    session: &caller.session,
                    placement,
                    project_id: Some(project_id),
                },
                &title,
                args.title.as_deref(),
                &recorded,
                started_at,
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] sidekick request={request_id}: work_start_record_failed: {cause}");
                drop(open);
                if request.has_stopped_task() {
                    return stopped();
                }
                return error(
                    "sidekick_record_failed",
                    "Prefrontal couldn't record the request, so it didn't start. Try again.",
                );
            }
            let mut record = WorkRecord {
                store: &self.store,
                request: &request_id,
                status: "cancelled",
            };
            let (_stop, cancellation) = tokio::sync::watch::channel(false);
            let call = SidekickCall {
                request_id: request_id.clone(),
                request: LaneRequest {
                    tasks: args.tasks,
                    caller_directory: caller.directory,
                    today: crate::sidekick::lanes::today(),
                },
                caller_session: caller.session,
                cancellation,
                progress,
                module: Some(ModuleResearch {
                    project_id: project_id.clone(),
                    usage: usage.clone(),
                    default_root: default_root.clone(),
                    request: Some(request.clone()),
                }),
                review_inputs,
            };
            let run = std::panic::AssertUnwindSafe(engine.run(call)).catch_unwind();
            let outcome = match pulse.supervise(run).await {
                Ok(outcome) => outcome,
                Err(_) => return cancelled(),
            };
            drop(open);
            let has_stopped_task = request.has_stopped_task();
            if has_stopped_task
                && outcome.as_ref().map_or(true, |outcome| {
                    !outcome.report().lanes.iter().any(|lane| lane.answered)
                })
            {
                return stopped();
            }
            match outcome {
                Ok(LeadOutcome::Partial { text, report })
                    if report.incomplete_reply().is_none()
                        && !report.lanes.iter().any(|lane| lane.answered) =>
                {
                    record.status = report.status();
                    error("sidekick_failed", &text)
                }
                Ok(
                    LeadOutcome::Completed { text, report } | LeadOutcome::Partial { text, report },
                ) => {
                    record.status = report.status();
                    let full = report.full_map_answer.as_deref().unwrap_or(&text);
                    match crate::sidekick_answers::tool_answer(
                        None,
                        crate::sidekick_answers::WorkShowCopy::Readable(
                            &self.sidekick_answer_directory(),
                        ),
                        &request_id,
                        full,
                    ) {
                        Ok(text) if !has_stopped_task && report.incomplete_reply().is_some() => {
                            SidekickToolReply::Error(text)
                        }
                        Ok(text) => SidekickToolReply::Completed(text),
                        Err(reason) => error("sidekick_answer_failed", &reason),
                    }
                }
                Ok(LeadOutcome::Error { cause, .. }) => {
                    record.status = "failed";
                    error(error_code(&cause), &cause)
                }
                Ok(LeadOutcome::Refused { error, .. }) => {
                    record.status = "failed";
                    SidekickToolReply::catalog_refusal(error)
                }
                Err(_) => {
                    record.status = "failed";
                    error(
                        "sidekick_runner_failed",
                        "The sidekick engine ended without an answer.",
                    )
                }
            }
        };
        let reply = tokio::select! {
            biased;
            () = wire_cancel => cancelled(),
            reply = work => reply,
        };
        SidekickToolReply::Module {
            reply: Box::new(reply),
            usage: usage.block(),
        }
    }
}
