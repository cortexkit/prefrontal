use super::*;

#[cfg(test)]
pub(super) async fn handle_module_bash_tool_call(
    route: RouteContext,
    call: ToolCallEnvelope,
) -> HandlerOutcome {
    handle_module_bash_tool_call_with_control(route, call, std::future::pending(), None).await
}

pub(super) async fn handle_module_bash_tool_call_with_control(
    route: RouteContext,
    call: ToolCallEnvelope,
    cancelled: impl std::future::Future<Output = ()>,
    keepalive: Option<Arc<dyn prefrontal_core_module::call_keepalive::Keepalive>>,
) -> HandlerOutcome {
    let Some(folder) = route.caller_project_from_stamp_or_unstamped_route().folder else {
        return error_body_outcome(project_required());
    };
    let Some(arguments) = call.arguments.as_object() else {
        return tool_error_result("invalid_request", "bash arguments must be an object");
    };
    let command = match required_string(arguments, "command") {
        Ok(value) => value,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let timeout_ms = match prefrontal_core_module::module_bash::timeout_ms(arguments) {
        Ok(timeout_ms) => timeout_ms,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let requested_workdir = arguments
        .get("workdir")
        .and_then(Value::as_str)
        .unwrap_or(".");
    let workdir =
        match prefrontal_core_module::manager_runtime::tool_provider::resolve_worktree_path(
            folder,
            requested_workdir,
        ) {
            Ok(path) => path,
            Err(message) => return tool_error_result("invalid_request", message),
        };
    if !workdir.is_dir() {
        return tool_error_result(
            "invalid_request",
            format!("bash workdir is not a directory: {}", workdir.display()),
        );
    }
    // Queueing for the blocking pool consumes the same wall-clock budget; a
    // consumer disconnect does not reset or remove the command's deadline.
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    let (stop, stopped) = tokio::sync::watch::channel(());
    let runtime = tokio::runtime::Handle::current();
    let mut process = tokio::task::spawn_blocking(move || {
        let check = prefrontal_core_module::call_keepalive::blocking_checkpoints(
            stopped, runtime, keepalive,
        );
        // The shared runner selects Git Bash on Windows and supervises the whole child tree.
        prefrontal_core_module::module_bash::run_checked(
            &command, &workdir, timeout_ms, deadline, check,
        )
    });
    let result = tokio::select! {
        biased;
        () = cancelled => {
            drop(stop);
            let _ = process.await;
            return tool_error_result("bash_cancelled", "bash was cancelled, and its command was stopped.");
        }
        result = &mut process => result,
    };
    drop(stop);
    match result {
        Ok(Ok(output)) => {
            let text = if output.timed_out {
                format!(
                    "{}\n[CORE_BASH_TIMED_OUT after {} ms]",
                    output.output, output.timeout_ms
                )
            } else {
                output.output.clone()
            };
            let error_code = (!output.success).then_some(if output.timed_out {
                "bash_timed_out"
            } else {
                "bash_command_failed"
            });
            tool_result(
                text,
                error_code,
                Some(serde_json::to_value(output).expect("bash result serializes")),
            )
        }
        Ok(Err(error)) => {
            tool_error_result("bash_start_failed", format!("cannot start bash: {error}"))
        }
        Err(error) => {
            tool_error_result("bash_worker_failed", format!("bash worker failed: {error}"))
        }
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn bash_pulses_from_process_checks_and_kills_the_group_on_cancel() {
    use prefrontal_core_module::call_keepalive::testing::Recording;
    use prefrontal_core_module::projects_consumer::ProjectResolveVia;
    use tokio::time::Duration;

    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let marker = scratch.path().join("child-pid");
    let route = RouteContext::from_project_stamp(
        scratch.path().to_path_buf(),
        "broca".into(),
        "ses_worker".into(),
        RouteSurface::ToolProvider,
        1,
        ProjectStampOutcome::Resolved {
            project_id: "pj-bash".into(),
            via: ProjectResolveVia::Registered,
        },
        1,
        false,
    );
    let pulses = Arc::new(Recording::default());
    let wire = pulses.clone();
    let (cancel, stopped) = tokio::sync::oneshot::channel::<()>();
    #[cfg(unix)]
    let mut child_pipe = {
        let fifo = scratch.path().join("child-exit");
        assert!(std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success());
        tokio::net::unix::pipe::OpenOptions::new()
            .open_receiver(fifo)
            .unwrap()
    };
    // The descendant reports its PID only after opening the FIFO, and keeps
    // the write end across exec. The outer shell does not hold a write end.
    #[cfg(unix)]
    let command = "bash -c 'echo $$ > child-pid; exec sleep 600' > child-exit & wait";
    // Git Bash's $! is an MSYS PID. Have a native child report the PID Win32 can probe.
    #[cfg(windows)]
    let command = "powershell.exe -NoProfile -NonInteractive -Command 'Set-Content -Path child-pid -Value $PID -Encoding ascii; Start-Sleep -Seconds 600'";
    let work = tokio::spawn(async move {
        handle_module_bash_tool_call_with_control(
            route,
            ToolCallEnvelope {
                name: "bash".into(),
                arguments: json!({"command": command}),
                ..Default::default()
            },
            async {
                let _ = stopped.await;
            },
            Some(wire),
        )
        .await
    });
    let guard = std::time::Instant::now() + Duration::from_secs(5);
    let pid = loop {
        if let Ok(pid) = std::fs::read_to_string(&marker) {
            if let Ok(pid) = pid.trim().parse::<u32>() {
                break pid;
            }
        }
        assert!(
            !work.is_finished() && std::time::Instant::now() < guard,
            "command did not start"
        );
        tokio::task::yield_now().await;
    };
    assert!(prefrontal_process::process_is_alive(pid));
    for expected in 1..=2 {
        tokio::time::advance(Duration::from_secs(30)).await;
        while pulses.0.lock().unwrap().len() < expected {
            assert!(
                !work.is_finished() && std::time::Instant::now() < guard,
                "no pulse after advancing the process supervisor"
            );
            tokio::task::yield_now().await;
        }
    }
    #[cfg(unix)]
    let mut byte = [0];
    #[cfg(unix)]
    let mut child_exit = {
        use tokio::io::AsyncReadExt;
        Box::pin(child_pipe.read(&mut byte))
    };
    #[cfg(unix)]
    assert!(futures_util::poll!(&mut child_exit).is_pending());
    cancel.send(()).unwrap();
    let HandlerOutcome::Response(bytes) = work.await.unwrap() else {
        panic!("expected reply")
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["errorCode"],
        "bash_cancelled"
    );
    // Reaping the shell does not wait for the descendant to act on SIGKILL.
    // EOF observes the descendant releasing its FD, even if it is still a zombie.
    #[cfg(unix)]
    {
        tokio::time::resume();
        let read = tokio::time::timeout(Duration::from_secs(5), child_exit)
            .await
            .unwrap_or_else(|_| panic!("process {pid} survived CANCEL"))
            .expect("read child's exit pipe");
        tokio::time::pause();
        assert_eq!(read, 0, "expected EOF on child's exit pipe");
    }
    #[cfg(not(unix))]
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while prefrontal_process::process_is_alive(pid) {
            assert!(
                std::time::Instant::now() < deadline,
                "process {pid} survived CANCEL"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    tokio::time::advance(Duration::from_secs(90)).await;
    assert_eq!(pulses.0.lock().unwrap().len(), 2);
}
