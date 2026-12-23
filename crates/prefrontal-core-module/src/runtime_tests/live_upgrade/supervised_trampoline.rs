use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

pub(super) fn stage(root: &Path, module: &Path) -> PathBuf {
    // On macOS the supervisor refuses to spawn without a configured privacy
    // trampoline. Adapt its argv to a libtest entry, then use subc's native
    // trampoline for both the probe and the exec. The copy has a different
    // inode so the supervisor can distinguish it from the final module image.
    fs::copy(module, root.join("trampoline-bin")).unwrap();
    let wrapper = root.join("privacy-trampoline");
    fs::write(&wrapper, WRAPPER).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    wrapper
}

const WRAPPER: &str = r#"#!/bin/sh
n=0
for arg do
    export "PREFRONTAL_TRAMPOLINE_ARG_$n=$arg"
    n=$((n+1))
done
export PREFRONTAL_TRAMPOLINE_ARG_COUNT="$n"
bin=${0%/*}/trampoline-bin
if [ "$#" -eq 2 ] && [ "$2" = --probe-suspended ]; then
    output=$("$bin" --ignored --exact live_upgrade::supervised_tests::trampoline::privacy_process --nocapture) || exit "$?"
    # Strip libtest's banner; the daemon checks the native probe's last line.
    printf '%s\n' "${output##*
}"
else
    exec "$bin" --ignored --exact live_upgrade::supervised_tests::trampoline::privacy_process --nocapture
fi
"#;

#[test]
#[ignore = "entry point for the macOS supervisor, not a standalone test"]
fn privacy_process() {
    let count: usize = std::env::var("PREFRONTAL_TRAMPOLINE_ARG_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    let args: Vec<_> = (0..count)
        .map(|index| std::env::var_os(format!("PREFRONTAL_TRAMPOLINE_ARG_{index}")).unwrap())
        .collect();
    subc_os::privacy_identity::trampoline_main(&args);
    panic!("supervisor did not request a trampoline operation");
}
