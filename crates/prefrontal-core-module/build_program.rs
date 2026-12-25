//! `build.rs` is shared with the crates that include it. Only this package
//! builds the program, so only here it gets what Windows shows for it.

use cortexkit_windows_program_info::{embed, module_name, Program};

#[path = "build.rs"]
mod shared;

fn main() {
    embed(&Program {
        file: "ck-prefrontal",
        description: module_name("prefrontal"),
        version: env!("CARGO_PKG_VERSION"),
    });
    println!("cargo:rerun-if-changed=build_program.rs");
    shared::main();
}
