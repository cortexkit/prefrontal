//! Built directly with rustc for Windows. The test helper supplies the sidecars.

use std::{env, ffi::OsString, fs, io, os::windows::ffi::OsStringExt, process};

fn main() {
    match run() {
        Ok(code) => process::exit(code),
        Err(error) => {
            eprintln!("fake tool: {error}");
            process::exit(1);
        }
    }
}

fn run() -> io::Result<i32> {
    let executable = env::current_exe()?;
    let bytes = fs::read(executable.with_extension("fake-tool.paths"))?;
    let (units, remainder) = bytes.as_chunks::<2>();
    let paths: Vec<u16> = units.iter().copied().map(u16::from_le_bytes).collect();
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid fake tool path sidecar");
    let mut paths = paths.split(|unit| *unit == 0);
    let shell = paths.next().ok_or_else(invalid)?;
    let script = paths.next().ok_or_else(invalid)?;
    if !remainder.is_empty() || shell.is_empty() || script.is_empty() || paths.next().is_some() {
        return Err(invalid());
    }

    let mut msys = env::var_os("MSYS").unwrap_or_default();
    if !msys.is_empty() {
        msys.push(" ");
    }
    msys.push("noglob");
    let status = process::Command::new(OsString::from_wide(shell))
        .env("MSYS", msys)
        .arg("--")
        .arg(OsString::from_wide(script))
        .args(env::args_os().skip(1))
        .status()?;
    status
        .code()
        .ok_or_else(|| io::Error::other("shell returned no exit code"))
}
