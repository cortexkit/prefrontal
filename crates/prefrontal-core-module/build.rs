use cortexkit_windows_program_info::{embed, module_name, Program};
use sha2::{Digest, Sha256};

fn main() {
    // The name, version and icon that Windows shows for the program.
    embed(&Program {
        file: "ck-prefrontal",
        description: module_name("prefrontal"),
        version: env!("CARGO_PKG_VERSION"),
    });
    // Compile and embed the wrapper for core's target so a standalone core deployment
    // can install it without a separate helper binary or a runtime Rust compiler.
    let source = "../prefrontal-build-slot/src/main.rs";
    println!("cargo:rerun-if-changed={source}");
    println!("cargo:rerun-if-changed=../prefrontal-build-slot/src/windows.rs");
    let wrapper_name = if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        "prefrontal-build-slot.exe"
    } else {
        "prefrontal-build-slot"
    };
    let output = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join(wrapper_name);
    println!("cargo:rustc-env=PREFRONTAL_BUILD_SLOT_BINARY={wrapper_name}");
    let mut rustc = std::process::Command::new(std::env::var_os("RUSTC").unwrap());
    // The embedded helper must use Cargo's linker too, or it can require a
    // newer glibc than the Linux release that installs it.
    println!("cargo:rerun-if-env-changed=RUSTC_LINKER");
    if let Some(linker) = std::env::var_os("RUSTC_LINKER") {
        let mut flag = std::ffi::OsString::from("-Clinker=");
        flag.push(linker);
        rustc.arg(flag);
    }
    // This rustc invocation does not receive Cargo's target flags. Match the
    // effective Windows MSVC CRT mode so the embedded wrapper needs no extra DLLs.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows")
        && std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc")
        && std::env::var("CARGO_CFG_TARGET_FEATURE")
            .is_ok_and(|features| features.split(',').any(|feature| feature == "crt-static"))
    {
        rustc.arg("-Ctarget-feature=+crt-static");
    }
    // A release build renames its build folders in panic messages. The wrapper is
    // part of the released program, so it needs the same renames.
    let flags = std::env::var("CARGO_ENCODED_RUSTFLAGS").unwrap_or_default();
    rustc.args(
        flags
            .split('\x1f')
            .filter(|flag| flag.starts_with("--remap-path-prefix=")),
    );
    let status = rustc
        .args([
            "--edition=2021",
            "--crate-name",
            "prefrontal_build_slot",
            "--target",
        ])
        .arg(std::env::var_os("TARGET").unwrap())
        // The precompiled standard library and the C library that Zig links bring
        // debug information along. It names the folders of the compilers and of the
        // checkout, and no flag renames them there. Cargo strips it from release
        // programs, but not from this wrapper.
        .args(["-C", "opt-level=2", "-C", "strip=debuginfo", source, "-o"])
        .arg(output)
        .status()
        .expect("compile build-slot wrapper");
    assert!(status.success(), "build-slot wrapper compilation failed");
    println!("cargo:rerun-if-env-changed=CK_BUILD_GIT_SHA");
    println!("cargo:rerun-if-env-changed=CK_BUILD_GIT_DIRTY");
    println!("cargo:rerun-if-changed=../../Cargo.lock");
    let revision = std::env::var("CK_BUILD_GIT_SHA").ok().filter(|revision| {
        revision.len() == 40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit())
    });
    // Missing or malformed dirty flags must not certify a revision as clean.
    let dirty = std::env::var("CK_BUILD_GIT_DIRTY").as_deref() != Ok("false");
    println!(
        "cargo:rustc-env=PREFRONTAL_BUILD_GIT_SHA={}",
        revision.as_deref().unwrap_or("unknown")
    );
    println!("cargo:rustc-env=PREFRONTAL_BUILD_GIT_DIRTY={dirty}");
    let lock_digest = std::fs::read("../../Cargo.lock")
        .ok()
        .map(|contents| format!("{:x}", Sha256::digest(contents)));
    println!(
        "cargo:rustc-env=PREFRONTAL_BUILD_LOCK_DIGEST={}",
        lock_digest.as_deref().unwrap_or("unknown")
    );
}
