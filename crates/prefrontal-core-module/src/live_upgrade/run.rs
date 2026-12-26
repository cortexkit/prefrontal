use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_module::daemon_log;
use prefrontal_core_module::lock_recovery::{self, LockRecovery};
use prefrontal_core_module::shutdown::{self, ExitReport, RequestLedger};
use subc_client_rs::{ServeOptions, SubcModuleError};

use super::Lifecycle;
use crate::{
    stall_watchdog, startup::starting_manifest, CoreHandler, ModuleConfig, ModuleError,
    ProjectsRegistryConfig, PREFRONTAL_MODULE_ID,
};

pub(super) const LIVE_UPGRADE_ENABLED: bool = cfg!(any(target_os = "linux", target_os = "macos"));

// After the connection-end handoff: one second each for overlays, the sidekick
// store, the runtime and report output.
const REPORT_WRITE_GRACE: Duration = Duration::from_secs(1);

pub(super) fn production_options() -> ServeOptions {
    ServeOptions::default().with_live_upgrade(LIVE_UPGRADE_ENABLED)
}

pub(crate) fn serve_process(connection_file_path: PathBuf) -> Result<(), ModuleError> {
    serve_process_with(
        connection_file_path,
        production_options(),
        #[cfg(test)]
        None,
    )
}

pub(super) fn serve_process_with(
    connection_file_path: PathBuf,
    options: ServeOptions,
    #[cfg(test)] observe: Option<fn(&CoreHandler)>,
) -> Result<(), ModuleError> {
    if let Err(error) = daemon_log::install() {
        eprintln!("[{PREFRONTAL_MODULE_ID}] daemon log unavailable: {error}");
    }
    prefrontal_core_module::engram_catalog::write_startup_catalog();
    let config = ModuleConfig::from_env(connection_file_path)?;
    // Built by hand rather than with `#[tokio::main]`: dropping a runtime waits
    // for every running `spawn_blocking` task, and core must be able to exit
    // without waiting for them (see `shutdown`).
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| ModuleError::Message(format!("start the async runtime: {error}")))?;
    let requests = RequestLedger::new();
    let (served, sidekick_interrupted) = runtime.block_on(async {
        shutdown::start_diagnostic_shutdown_holders();
        run(
            config,
            Arc::clone(&requests),
            options,
            #[cfg(test)]
            observe,
        )
        .await
    });

    close_process(
        runtime,
        &requests,
        served,
        sidekick_interrupted,
        emit_report,
    )
}

pub(super) fn close_process(
    runtime: tokio::runtime::Runtime,
    requests: &RequestLedger,
    served: Result<(), ModuleError>,
    sidekick_interrupted: usize,
    emit: impl FnOnce(&str),
) -> Result<(), ModuleError> {
    let report = ExitReport {
        requests: requests.unfinished(),
        blocking_work_left: shutdown::shut_down_runtime(runtime),
        sidekick_interrupted,
    };
    finish_run(served, report, emit)
}

fn emit_report(line: &str) {
    let line = line.to_owned();
    let (done, finished) = std::sync::mpsc::channel();
    // A supervisor's stderr pipe can be full. Don't turn the final diagnostic
    // into an unbounded write on the process's exit path.
    if std::thread::Builder::new()
        .name("prefrontal-exit-report".into())
        .spawn(move || {
            use std::io::Write;
            let _ = writeln!(std::io::stderr(), "{line}");
            let _ = done.send(());
        })
        .is_ok()
    {
        let _ = finished.recv_timeout(REPORT_WRITE_GRACE);
    }
}

async fn run(
    config: ModuleConfig,
    requests: Arc<RequestLedger>,
    options: ServeOptions,
    #[cfg(test)] observe: Option<fn(&CoreHandler)>,
) -> (Result<(), ModuleError>, usize) {
    let projects_registry = ProjectsRegistryConfig::from_startup_env(&config.connection_file_path);
    let handler = CoreHandler::new(
        config.module_id.clone(),
        config.connection_file_path.clone(),
        requests,
        projects_registry.clone(),
    );
    handler
        .inner
        .live_upgrade
        .register_primary(config.connection_file_path.clone());
    let (early, mut initial_config) = tokio::sync::mpsc::channel(1);
    let _ = handler.inner.initial_config.set(early);
    handler.inner.runtime_lag.start("main runtime");
    let markers = handler.inner.dispatch_markers.clone();
    let _watchdog = stall_watchdog::StallWatchdog::spawn(markers.clone())
        .map_err(|error| {
            eprintln!("[{PREFRONTAL_MODULE_ID}] dispatch stall watchdog unavailable: {error}");
        })
        .ok();
    let (handle, serving) = match markers
        .track(options.serve_with_handle(
            &config.connection_file_path,
            starting_manifest(&config.module_id, &projects_registry),
            handler.clone(),
        ))
        .await
    {
        Ok(Some((handle, serving))) => (handle, serving),
        Ok(None) => {
            return (
                Err(ModuleError::Serve(
                    SubcModuleError::ConnectionClosedBeforeHelloAck,
                )),
                0,
            )
        }
        Err(error) => return (Err(ModuleError::Serve(error)), 0),
    };
    let _ = handler.inner.confirm_handle.set(handle.clone());
    let _ = handler.inner.served_by.set(Arc::new(handle.clone()));
    let served = drive(
        &handler.inner.live_upgrade,
        lock_recovery::process(),
        markers.track(serving),
        async {
            handler
                .startup_with_config(&handle, &mut initial_config)
                .await?;
            #[cfg(test)]
            if let Some(observe) = observe {
                observe(&handler);
            }
            Ok(())
        },
    )
    .await;
    let sidekick_interrupted = bounded_cleanup(&handler).await;
    (served, sidekick_interrupted)
}

async fn bounded_cleanup(handler: &CoreHandler) -> usize {
    if let Some(state) = handler.state() {
        // The SDK has already closed the connection to new sends. These two
        // cleanups persist local recovery state; neither writes a final frame.
        let work = Arc::clone(&state.manager.work);
        let mut drain = tokio::spawn(async move { work.drain_runner_control_on_shutdown().await });
        match tokio::time::timeout(shutdown::BLOCKING_WORK_GRACE, &mut drain).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(%error, "runner control overlay shutdown drain failed")
            }
            Err(_) => {
                drain.abort();
                tracing::warn!("runner control overlay shutdown drain timed out");
            }
        }
        // The handoff touches SQLite and can wait for a busy writer. Keep it
        // off the serving future so the shutdown deadline can still advance.
        let mut handoff = tokio::task::spawn_blocking(move || {
            let awake = &state.manager.work.awake;
            awake.note_stop(&state.store, prefrontal_base::clock::now_ms());
            state.manager.interrupt_detached_sidekick_for_shutdown()
        });
        match tokio::time::timeout(shutdown::BLOCKING_WORK_GRACE, &mut handoff).await {
            Ok(Ok(count)) => count,
            Ok(Err(_)) | Err(_) => {
                handoff.abort();
                0
            }
        }
    } else {
        0
    }
}

pub(super) async fn drive(
    lifecycle: &Lifecycle,
    recovery: &LockRecovery,
    serving: impl Future<Output = Result<(), SubcModuleError>>,
    startup: impl Future<Output = Result<(), ModuleError>>,
) -> Result<(), ModuleError> {
    lifecycle.mark_driven();
    tokio::pin!(serving);
    // The SDK frame reader must run alongside startup to receive config and
    // scope replies. A terminal decision drops both without asking it to stop.
    let boot = tokio::select! {
        biased;
        decision = lifecycle.wait_for_exit(recovery) => return decision.into_outcome(),
        ended = &mut serving => return prefer_decision(lifecycle, ended.map_err(ModuleError::Serve)),
        boot = startup => prefer_decision(lifecycle, boot),
    };
    boot?;
    tokio::select! {
        biased;
        decision = lifecycle.wait_for_exit(recovery) => decision.into_outcome(),
        ended = serving => prefer_decision(lifecycle, ended.map_err(ModuleError::Serve)),
    }
}

// An SDK callback can record a decision in the same poll that serving ends.
fn prefer_decision(
    lifecycle: &Lifecycle,
    ended: Result<(), ModuleError>,
) -> Result<(), ModuleError> {
    match lifecycle.decision() {
        Some(decision) => decision.into_outcome(),
        None => ended,
    }
}

pub(crate) fn finish_run(
    served: Result<(), ModuleError>,
    report: ExitReport,
    emit: impl FnOnce(&str),
) -> Result<(), ModuleError> {
    let ending = match &served {
        Ok(()) => "the daemon connection ended".to_string(),
        Err(error) => format!("serving failed ({error})"),
    };
    emit(&report.line(&ending));
    served
}
