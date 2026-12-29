//! Process startup after the doctor's deliberately minimal dispatch.

#[cfg(all(test, not(all(feature = "fault-seams", feature = "test-support"))))]
compile_error!(
    "The tests of ck-prefrontal need two features. Run `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --lib --bins`."
);

use std::process::ExitCode;

use super::*;

pub(super) fn main() -> Result<ExitCode, ModuleError> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    if args.first().is_some_and(|arg| arg == "doctor") {
        return Ok(doctor::run(&args[1..]));
    }
    // Install AWS-LC first: rustls cannot choose a default with both AWS-LC and the bus's ring linked.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // Keep production behaviour in test builds too (see `prefrontal_base::test_mode`).
    prefrontal_base::test_mode::mark_binary_process();
    // Read the launch nonce before spawning any child, so no child inherits
    // the daemon's pipe. HELLO and reserved route opens reuse the cached nonce.
    let _ = subc_os::launch_nonce();
    // Library code reports failures through `tracing`; without this subscriber
    // those warnings and errors never reach core's stderr log.
    if let Err(error) = core_log::install(core_log::stderr_sink()) {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: tracing subscriber not installed: {error}");
    }
    if args.first().is_some_and(|arg| arg == "restore") {
        return Ok(prefrontal_core_module::restore::command::run(&args[1..]));
    }
    let startup = startup_args::parse_startup_mode(args).map_err(ModuleError::Message)?;
    let connection_file_path = match startup {
        StartupMode::Help => {
            // Usage goes to stdout and wins over every other argument, so
            // it runs before any check, store, daemon, network or file access.
            cortexkit_cli_output::out!("{}", startup_args::usage_text());
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::Version => {
            cortexkit_cli_output::outln!("{}", startup_args::version_text());
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::PrintManifest => {
            print_manifest()?;
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::Manifest => {
            print_module_manifest()?;
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::Causes => {
            printed_manifest::print_whole(prefrontal_core::causes::list().to_json())?;
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::CheckConfig => {
            check_core_config_files()?;
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::RemoveIdleBuildOutput { store, dry_run } => {
            remove_idle_build_output(&store, dry_run)?;
            return Ok(ExitCode::SUCCESS);
        }
        StartupMode::Serve(connection_file_path) => connection_file_path,
    };
    prefrontal_core_module::freed_memory::return_large_buffers();
    // Prove once, before the first child, that children are created with
    // posix_spawn and disclaimed of core's macOS privacy-permission responsibility. The canary
    // is one spawn attempt that creates no child; the health report then reads
    // its cached answer.
    #[cfg(target_os = "macos")]
    let _ = prefrontal_process::native_route_verified();
    #[cfg(feature = "fault-seams")]
    if !historical_fixture_path_allowed(&connection_file_path) {
        return Err(ModuleError::Message("fault_seams_binary: historical fixture build cannot serve production; rebuild without fault-seams".into()));
    }
    live_upgrade::serve_process(connection_file_path).map(|()| ExitCode::SUCCESS)
}
