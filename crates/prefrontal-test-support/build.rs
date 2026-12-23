fn main() {
    let source = "build_support/fake_tool_shim.rs";
    println!("cargo:rerun-if-changed={source}");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") {
        return;
    }

    let output =
        std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("fake-tool-shim.exe");
    let status = std::process::Command::new(std::env::var_os("RUSTC").unwrap())
        .args([
            "--edition=2021",
            "--crate-name",
            "fake_tool_shim",
            "--target",
        ])
        .arg(std::env::var_os("TARGET").unwrap())
        .args(["-C", "opt-level=2", source, "-o"])
        .arg(output)
        .status()
        .expect("compile fake-tool shim");
    assert!(status.success(), "fake-tool shim compilation failed");
}
