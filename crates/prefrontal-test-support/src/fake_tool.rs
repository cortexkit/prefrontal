use std::{
    fs, io,
    path::{Component, Path, PathBuf},
};

/// Write a fake command into an existing test-owned directory and return its path.
/// Pass the complete `#!/bin/sh` script. Put `dir` first on the child's `PATH`
/// to invoke the fake by its bare `name`, with no platform-specific suffix.
///
/// Unix runs the script directly. Windows runs a private `<name>.exe` shim with
/// sidecars for the script and Git for Windows' `sh.exe`, resolved at creation
/// time. The shim disables MSYS startup globbing, passes the arguments and exit
/// code through, and works even when the child's `PATH` has no real `git`.
/// Leave the Windows fake in its original directory with its sidecars.
pub fn write_fake_tool(dir: &Path, name: &str, script: impl AsRef<[u8]>) -> io::Result<PathBuf> {
    if !matches!(Path::new(name).components().next(), Some(Component::Normal(part)) if part == name)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "fake tool name must be a single file name",
        ));
    }
    write_platform_fake(dir, name, script.as_ref())
}

#[cfg(unix)]
fn write_platform_fake(dir: &Path, name: &str, script: &[u8]) -> io::Result<PathBuf> {
    use std::os::unix::fs::PermissionsExt;

    let executable = dir.join(name);
    fs::write(&executable, script)?;
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o755))?;
    Ok(executable)
}

#[cfg(windows)]
fn write_platform_fake(dir: &Path, name: &str, script: &[u8]) -> io::Result<PathBuf> {
    use std::os::windows::ffi::OsStrExt;

    let shell = &prefrontal_process::git_shells()?.sh;
    let executable = dir.join(format!("{name}.exe"));
    let script_path = executable.with_extension("fake-tool.sh");
    let absolute_script = std::path::absolute(&script_path)?;
    let shell_script = prefrontal_process::strip_windows_verbatim_prefix(&absolute_script);
    // Record paths as native UTF-16, with a NUL between them. The shell needs
    // the ordinary absolute script path even when current_exe() is verbatim.
    let paths: Vec<u8> = shell
        .as_os_str()
        .encode_wide()
        .chain([0])
        .chain(shell_script.as_os_str().encode_wide())
        .flat_map(u16::to_le_bytes)
        .collect();
    fs::write(&script_path, script)?;
    fs::write(executable.with_extension("fake-tool.paths"), paths)?;
    fs::write(
        &executable,
        include_bytes!(concat!(env!("OUT_DIR"), "/fake-tool-shim.exe")),
    )?;
    Ok(executable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScratchDir;
    use std::process::Command;

    fn bare_command(dir: &Path, name: &str) -> Command {
        let mut command = Command::new(name);
        // No real Git can be found on PATH when the shim runs.
        command.env("PATH", dir).current_dir(dir);
        command
    }

    #[test]
    fn fake_tool_is_found_by_bare_name_and_passes_exit_code() {
        let scratch = ScratchDir::new("fake-tool-by-name");
        let dir = scratch.join("directory with spaces");
        fs::create_dir(&dir).unwrap();
        let fake = write_fake_tool(
            &dir,
            "prefrontal-fake-probe",
            b"#!/bin/sh\nprintf '%s' \"$1\"\nexit 42\n",
        )
        .unwrap();
        assert_eq!(fake.parent(), Some(dir.as_path()));

        let output = bare_command(&dir, "prefrontal-fake-probe")
            .arg("two words")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(42), "{output:?}");
        assert_eq!(output.stdout, b"two words");
    }

    #[test]
    fn same_name_fake_tools_use_their_own_scripts() {
        let first = ScratchDir::new("fake-tool-first");
        let second = ScratchDir::new("fake-tool-second");
        let name = "prefrontal-fake-probe";
        write_fake_tool(first.path(), name, b"#!/bin/sh\nprintf 'first'\n").unwrap();
        write_fake_tool(second.path(), name, b"#!/bin/sh\nprintf 'second'\n").unwrap();

        for (scratch, expected) in [(&first, "first"), (&second, "second")] {
            let output = bare_command(scratch.path(), name).output().unwrap();
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, expected.as_bytes());
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_fake_git_records_literal_star_and_slash_argument() {
        let scratch = ScratchDir::new("fake-git-literal-arguments");
        write_fake_tool(
            scratch.path(),
            "git",
            b"#!/bin/sh\nprintf '%s\\000' \"$@\" > argv.bin\n",
        )
        .unwrap();
        fs::write(scratch.join("glob-match"), b"").unwrap();

        let output = bare_command(scratch.path(), "git")
            .env("MSYS", "glob")
            .args(["*", "/x"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(fs::read(scratch.join("argv.bin")).unwrap(), b"*\0/x\0");
    }
}
