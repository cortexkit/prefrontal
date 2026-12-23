use std::io::{self, Read};
use std::process::{ChildStdout, Stdio};

use prefrontal_process::{Command, StopPolicy};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum End {
    Eof,
    Cut,
}

pub(super) fn read_git<T>(
    mut command: Command,
    range: &str,
    read: impl FnOnce(ChildStdout) -> Result<(T, End), String>,
) -> Result<T, String> {
    let cannot_read = |error: io::Error| format!("cannot read comparison {range}: {error}");
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn_tree()
        .map_err(cannot_read)?;
    let stdout = child.stdout().take().expect("piped stdout");
    let mut stderr = child.stderr().take().expect("piped stderr");
    // Drain stderr independently so Git can report an error even if stdout is
    // blocked. Keep only a small diagnostic prefix, not another unbounded pipe.
    let diagnostic = std::thread::Builder::new().spawn(move || {
        let mut bytes = Vec::new();
        let _ = (&mut stderr).take(8_192).read_to_end(&mut bytes);
        let _ = io::copy(&mut stderr, &mut io::sink());
        bytes
    });
    let diagnostic = match diagnostic {
        Ok(diagnostic) => diagnostic,
        Err(error) => {
            let _ = child.stop(StopPolicy::READER_TOOLS);
            return Err(cannot_read(error));
        }
    };

    let output = read(stdout);
    let status = if matches!(&output, Ok((_, End::Eof))) {
        child.wait().map(Some)
    } else {
        // A budget stop is not a Git failure; no later output is needed.
        child.stop(StopPolicy::READER_TOOLS).map(|_| None)
    };
    let stderr = diagnostic.join().unwrap_or_default();
    let (value, _) = output?;
    if status
        .map_err(cannot_read)?
        .is_some_and(|status| !status.success())
    {
        return Err(format!(
            "cannot read comparison {range}: {}",
            String::from_utf8_lossy(&stderr)
        ));
    }
    Ok(value)
}
