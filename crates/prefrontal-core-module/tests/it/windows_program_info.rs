//! What Windows shows for the program, such as in the Task Manager.

use std::path::Path;

use cortexkit_windows_program_info::{check_program, module_name, Program};
use prefrontal_test_support::stage_test_binary;

#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    let program = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-prefrontal")));
    check_program(
        &program,
        &Program {
            file: "ck-prefrontal",
            description: module_name("prefrontal"),
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
