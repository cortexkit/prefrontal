use super::*;

#[test]
fn fast_children_do_not_wait_for_a_poll_tick() {
    let runs = [
        (
            "probe",
            (|command, deadline| {
                assert!(matches!(
                    run_bounded(command, deadline, 1024),
                    BoundedOutput::Exited { success: true, .. }
                ));
            }) as fn(Command, Instant),
        ),
        ("capture", |command, deadline| {
            assert!(
                run_bounded_capture(command, deadline, 1024)
                    .unwrap()
                    .success
            );
        }),
        ("separated", |command, deadline| {
            let result = run_bounded_output(command, None, deadline, 1024, 1024).unwrap();
            assert!(result.status.is_some_and(|status| status.success()));
        }),
    ];
    for (name, run) in runs {
        let mut times = [Duration::ZERO; 31];
        let mut baseline = [Duration::ZERO; 31];
        for (elapsed, baseline) in times.iter_mut().zip(&mut baseline) {
            // Use the same spawn path to account for the platform's process setup.
            // `true` writes nothing, so the baseline need not drain its pipes.
            let mut command = Command::new("/usr/bin/true");
            command
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(if name == "probe" {
                    Stdio::null()
                } else {
                    Stdio::piped()
                });
            let start = Instant::now();
            assert!(command.spawn_tree().unwrap().wait().unwrap().success());
            *baseline = start.elapsed();

            let command = Command::new("/usr/bin/true");
            let start = Instant::now();
            run(command, start + Duration::from_secs(10));
            *elapsed = start.elapsed();
        }
        times.sort_unstable();
        baseline.sort_unstable();
        // The median ignores occasional scheduling delays on a busy test machine.
        let median = times[times.len() / 2];
        let blocking_median = baseline[baseline.len() / 2];
        assert!(
            median < blocking_median + Duration::from_millis(4),
            "{name} median: {median:?}, blocking wait: {blocking_median:?}"
        );
        #[cfg(target_os = "linux")]
        assert!(
            median < Duration::from_millis(4),
            "{name} median: {median:?}"
        );
    }
}

fn assert_reaped(pid: &str) {
    let pid: libc::pid_t = pid.trim().parse().unwrap();
    assert!(pid > 0);
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        -1,
        "child {pid} still exists"
    );
    assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ESRCH));
}

#[test]
fn exit_after_output_closes_is_reported_and_reaped() {
    let output = run_bounded_output(
        shell("echo $$; exec 1>&- 2>&-; sleep 0.05; exit 17"),
        None,
        Instant::now() + Duration::from_secs(10),
        1024,
        1024,
    )
    .unwrap();
    assert_eq!(output.status.and_then(|status| status.code()), Some(17));
    assert_reaped(std::str::from_utf8(&output.stdout).unwrap());
}

#[test]
fn capture_reaps_a_child_that_closes_output_and_then_hits_its_deadline() {
    let output = run_bounded_capture(
        shell("echo $$; exec 1>&- 2>&-; exec sleep 30"),
        Instant::now() + Duration::from_millis(500),
        1024,
    )
    .unwrap();
    assert!(output.timed_out);
    assert_reaped(std::str::from_utf8(&output.output).unwrap());
}

#[test]
fn cancellation_wakes_an_idle_capture_and_reaps_its_child() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let marker = scratch.path().join("pid");
    let start = Instant::now();
    let mut checks = 0;
    let result = run_bounded_capture_checked(
        shell(&format!("echo $$ > '{}'; exec sleep 30", marker.display())),
        start + Duration::from_secs(10),
        1024,
        || {
            checks += 1;
            start.elapsed() < Duration::from_millis(250) || !marker.exists()
        },
    );
    assert!(result.unwrap_err().contains("cancelled"));
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(
        checks < 20,
        "idle supervisor checked cancellation {checks} times"
    );
    assert_reaped(&std::fs::read_to_string(marker).unwrap());
}
