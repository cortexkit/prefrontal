//! Environment lists for the child processes core spawns.

/// Installers must not replace the shared core hooks when a mason installs
/// dependencies. These switches are inherited by package-manager postinstalls.
/// Python pre-commit has no installer skip switch (SKIP only skips hook runs).
pub const HOOK_INSTALLER_ENV: [(&str, &str); 2] = [("LEFTHOOK", "0"), ("HUSKY", "0")];

/// The variables through which the daemon gives a module its identity, removed
/// from the environment of every agent-facing child core spawns. Holding the
/// launch nonce admits a connection as the module itself, and no such child
/// ever needs to act as core. `SUBC_LAUNCH_NONCE_FD` names the descriptor the
/// daemon passes the nonce on: core reads and closes that descriptor at
/// startup, so a child that inherited only the variable would fail its own
/// HELLO with `LaunchNonce(NotOpen)` instead of simply having no nonce.
pub const DAEMON_CREDENTIAL_ENV: [&str; 7] = [
    "SUBC_LAUNCH_NONCE",
    "SUBC_LAUNCH_NONCE_FD",
    "SUBC_LAUNCH_NONCE_PIPE",
    "SUBC_REGISTRATION_FD",
    "SUBC_REGISTRATION_PIPE",
    "SUBC_DAEMON_PID",
    "SUBC_MODULE_ID",
];
