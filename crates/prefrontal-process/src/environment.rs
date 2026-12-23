//! The environment every child process starts with.
//!
//! A child gets a short list of Prefrontal's own variables. Credentials and other settings
//! of the service stay out, and each caller adds what its command needs.

use std::ffi::{OsStr, OsString};

/// Whose rules apply. The rules take the system as a value, so the tests of every system
/// cover the rules for Windows.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum System {
    Unix,
    Windows,
}

pub(crate) const THIS_SYSTEM: System = if cfg!(windows) {
    System::Windows
} else {
    System::Unix
};

const HOME: &str = "HOME";
const USERPROFILE: &str = "USERPROFILE";
const HOMEDRIVE: &str = "HOMEDRIVE";
const HOMEPATH: &str = "HOMEPATH";

const EVERY_SYSTEM: [&str; 6] = ["PATH", HOME, "TMPDIR", "LANG", "USER", "LOGNAME"];

const WINDOWS_ONLY: [&str; 13] = [
    "SystemRoot",
    "SystemDrive",
    "windir",
    "ComSpec",
    "PATHEXT",
    "TEMP",
    "TMP",
    // Windows has no HOME of its own. Git, package managers and compilers find the
    // person's settings and caches through these.
    USERPROFILE,
    HOMEDRIVE,
    HOMEPATH,
    "APPDATA",
    "LOCALAPPDATA",
    "ProgramData",
];

/// The variables a child gets out of `own`, the environment of this process.
pub(crate) fn for_child(
    system: System,
    own: impl IntoIterator<Item = (OsString, OsString)>,
) -> Vec<(OsString, OsString)> {
    let mut passed: Vec<_> = own
        .into_iter()
        .filter(|(key, _)| is_passed_on(system, key))
        .collect();
    if system == System::Windows {
        name_the_home(&mut passed);
    }
    passed
}

fn is_passed_on(system: System, key: &OsStr) -> bool {
    let Some(key) = key.to_str() else {
        return false;
    };
    match system {
        System::Unix => EVERY_SYSTEM.contains(&key) || key.starts_with("LC_"),
        // Windows compares the names of variables without regard to case.
        System::Windows => {
            EVERY_SYSTEM
                .iter()
                .chain(&WINDOWS_ONLY)
                .any(|allowed| key.eq_ignore_ascii_case(allowed))
                || key
                    .get(..3)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("LC_"))
        }
    }
}

/// Set `HOME` to the person's profile folder when nobody set it, as Git for Windows does.
/// Tools that come from Unix look for their settings there and nowhere else: without it,
/// `git config --global` ends with "$HOME not set".
fn name_the_home(environment: &mut Vec<(OsString, OsString)>) {
    if value(environment, HOME).is_some() {
        return;
    }
    let home = value(environment, USERPROFILE)
        .map(OsStr::to_owned)
        .or_else(|| {
            let mut home = value(environment, HOMEDRIVE)?.to_owned();
            home.push(value(environment, HOMEPATH)?);
            Some(home)
        });
    if let Some(home) = home {
        environment.retain(|(key, _)| !key.eq_ignore_ascii_case(HOME));
        environment.push((HOME.into(), home));
    }
}

/// The value of a Windows variable that is set and not empty.
fn value<'a>(environment: &'a [(OsString, OsString)], name: &str) -> Option<&'a OsStr> {
    environment
        .iter()
        .find(|(key, value)| key.eq_ignore_ascii_case(name) && !value.is_empty())
        .map(|(_, value)| value.as_os_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child(system: System, own: &[(&str, &str)]) -> Vec<(String, String)> {
        let mut passed: Vec<_> = for_child(
            system,
            own.iter()
                .map(|(key, value)| (OsString::from(key), OsString::from(value))),
        )
        .into_iter()
        .map(|(key, value)| (key.into_string().unwrap(), value.into_string().unwrap()))
        .collect();
        passed.sort();
        passed
    }

    fn home(own: &[(&str, &str)]) -> Vec<String> {
        child(System::Windows, own)
            .into_iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case("HOME"))
            .map(|(_, value)| value)
            .collect()
    }

    /// What the CortexKit service hands a module on Windows, with secrets beside it.
    const WINDOWS_SERVICE: [(&str, &str); 14] = [
        ("APPDATA", r"C:\Users\example\AppData\Roaming"),
        ("ComSpec", r"C:\Windows\system32\cmd.exe"),
        ("HOMEDRIVE", "C:"),
        ("HOMEPATH", r"\Users\example"),
        ("LOCALAPPDATA", r"C:\Users\example\AppData\Local"),
        ("Path", r"C:\Windows;C:\Program Files\Git\cmd"),
        ("ProgramData", r"C:\ProgramData"),
        ("SystemRoot", r"C:\Windows"),
        ("TEMP", r"C:\Users\example\AppData\Local\Temp"),
        ("USERPROFILE", r"C:\Users\example"),
        ("lc_ctype", "C"),
        ("GITHUB_TOKEN", "secret"),
        ("HOMESHARE", r"\\server\example"),
        ("SUBC_LAUNCH_NONCE", "secret"),
    ];

    #[test]
    fn a_windows_child_finds_the_persons_folders_and_gets_a_home() {
        let mut expected: Vec<_> = WINDOWS_SERVICE[..11]
            .iter()
            .chain(&[("HOME", r"C:\Users\example")])
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        expected.sort();
        assert_eq!(child(System::Windows, &WINDOWS_SERVICE), expected);
    }

    #[test]
    fn a_windows_home_is_only_filled_in_when_nobody_set_it() {
        let profile = ("USERPROFILE", r"C:\Users\example");
        let drive = ("HOMEDRIVE", "D:");
        let path = ("HOMEPATH", r"\people\example");
        for (own, expected) in [
            (vec![("HOME", r"E:\mine"), profile], Some(r"E:\mine")),
            (vec![("home", r"E:\mine"), profile], Some(r"E:\mine")),
            (vec![("HOME", ""), profile], Some(r"C:\Users\example")),
            (vec![profile, drive, path], Some(r"C:\Users\example")),
            (
                vec![("USERPROFILE", ""), drive, path],
                Some(r"D:\people\example"),
            ),
            (vec![drive, path], Some(r"D:\people\example")),
            (vec![drive], None),
            (vec![path], None),
        ] {
            assert_eq!(home(&own), Vec::from_iter(expected), "{own:?}");
        }
    }

    #[test]
    fn a_unix_child_keeps_exactly_its_short_list() {
        let own = [
            ("HOME", "/home/example"),
            ("LANG", "C"),
            ("LC_CTYPE", "C"),
            ("LOGNAME", "example"),
            ("PATH", "/usr/bin"),
            ("TMPDIR", "/tmp"),
            ("USER", "example"),
            ("USERPROFILE", "/profile"),
            ("lc_all", "C"),
            ("path", "/other"),
            ("TEMP", "/temp"),
        ];
        let expected: Vec<_> = own[..7]
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        assert_eq!(child(System::Unix, &own), expected);
        assert!(child(System::Unix, &[("USERPROFILE", "/profile")]).is_empty());
    }

    /// Git reads and writes the person's settings although the service has no HOME. Both
    /// steps run in a copy of this test whose profile is a throwaway folder.
    #[cfg(windows)]
    #[test]
    fn git_finds_the_persons_settings_without_a_home() {
        const PROFILE: &str = "PREFRONTAL_TEST_PROFILE";
        const NAME: &str = "environment::tests::git_finds_the_persons_settings_without_a_home";
        if let Some(profile) = std::env::var_os(PROFILE) {
            assert_eq!(std::env::var_os("HOME"), None);
            let git = |args: &[&str]| {
                let mut git = crate::Command::git();
                let home = git
                    .get_envs()
                    .find(|(key, _)| key.eq_ignore_ascii_case("HOME"))
                    .and_then(|(_, home)| home);
                // The write below must never reach the settings of whoever runs this test.
                assert_eq!(home, Some(profile.as_os_str()));
                let output = git.args(args).output().unwrap();
                assert!(output.status.success(), "git {args:?}: {output:?}");
                String::from_utf8(output.stdout).unwrap().trim().to_owned()
            };
            assert_eq!(
                git(&["config", "--global", "--get", "user.name"]),
                "Example Person"
            );
            assert_eq!(git(&["config", "--get", "user.name"]), "Example Person");
            git(&["config", "--global", "user.email", "person@example.invalid"]);
            return;
        }
        let scratch = prefrontal_test_support::ScratchDir::new("child-home");
        let profile = crate::strip_windows_verbatim_prefix(scratch.path());
        let settings = profile.join(".gitconfig");
        std::fs::write(&settings, "[user]\n\tname = Example Person\n").unwrap();
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", NAME, "--nocapture"])
                .current_dir(scratch.path())
                .env_remove("HOME")
                .env_remove("HOMEDRIVE")
                .env_remove("HOMEPATH")
                .env("USERPROFILE", profile.as_ref())
                .env(PROFILE, profile.as_ref())
                .output()
                .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && text.contains("1 passed"),
            "{text}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(std::fs::read_to_string(&settings)
            .unwrap()
            .contains("person@example.invalid"));
    }
}
