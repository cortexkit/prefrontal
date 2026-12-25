//! What Windows shows for the program, such as in the Task Manager.

use cortexkit_windows_program_info::{check_program, module_name, Program};

#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    check_program(
        env!("CARGO_BIN_EXE_ck-prefrontal").as_ref(),
        &Program {
            file: "ck-prefrontal",
            description: module_name("prefrontal"),
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
