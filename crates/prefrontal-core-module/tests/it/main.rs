//! Tests that start this package's own program. Cargo names it (`CARGO_BIN_EXE_ck-prefrontal`)
//! only to tests of the same package. All others are in `prefrontal-runtime-tests`.

mod cli_help;
mod core_config_startup;
mod doctor;
#[cfg(windows)]
mod windows_program_info;
