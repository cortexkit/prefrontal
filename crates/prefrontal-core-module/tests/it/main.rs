//! Tests that start this package's own program. Cargo tells its path only to tests of the
//! same package. All others are in `prefrontal-runtime-tests`.

mod cli_help;
mod core_config_startup;
mod damaged_startup;
mod doctor;
mod restore_command;
#[cfg(windows)]
mod windows_program_info;
