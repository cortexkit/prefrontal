use super::*;

#[test]
fn folder_browse_places_use_the_platform_home_and_local_drive_labels() {
    let reply = dispatch(json!({})).unwrap();
    let places = reply["places"].as_array().unwrap();
    assert_eq!(places[0]["kind"], "home");
    assert_eq!(places[0]["label"], "Home");
    assert!(Path::new(places[0]["path"].as_str().unwrap()).is_absolute());
    let drive = places
        .iter()
        .find(|place| place["kind"] == "drive")
        .unwrap();
    #[cfg(unix)]
    assert_eq!(drive["path"], "/");
    let label = drive["label"].as_str().unwrap();
    assert!(!label.is_empty());
    #[cfg(target_os = "macos")]
    assert_ne!(label, "/", "the startup volume needs a display label");
}

/// Windows sets no `HOME`. A person still finds their profile folder there, opens it, and can
/// choose a folder in it as a project, but not the profile or anything above it.
#[test]
fn folder_browse_leads_to_a_project_without_home() {
    use crate::project_root_guard::check_project_root;
    use prefrontal_test_support::{
        current_test_exe, fenced_command, fenced_subc_env_dir, ScratchDir, NATIVE_USER_HOME_ENV,
    };
    const TEST: &str = "folder_browse::tests::folder_browse_leads_to_a_project_without_home";
    const ROOT: &str = "PREFRONTAL_BROWSE_WITHOUT_HOME";
    let profile = |root: &Path| fenced_subc_env_dir(root, NATIVE_USER_HOME_ENV);

    if let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) {
        let profile = profile(&root);
        let choose = |path: &Path| check_project_root(path, "browse-test");
        if cfg!(unix) {
            // Nothing else names the person's folder there.
            assert_eq!(dispatch(json!({})).unwrap_err().code, "path_denied");
            assert!(choose(&profile.join("Garden")).is_err());
            return;
        }
        if let Some(named) = std::env::var_os("HOME").map(PathBuf::from) {
            assert!(choose(&named).is_err());
            choose(&named.join("Garden")).unwrap();
        }

        let path = |value: &Value| PathBuf::from(value["path"].as_str().unwrap());
        let places = dispatch(json!({})).unwrap();
        let places = places["places"].as_array().unwrap();
        assert_eq!(places[0]["kind"], "home");
        assert_eq!(
            path(&places[0]).canonicalize().unwrap(),
            profile.canonicalize().unwrap()
        );
        let home = dispatch(json!({"path": places[0]["path"]})).unwrap();
        let garden = home["folders"]
            .as_array()
            .unwrap()
            .iter()
            .find(|folder| folder["name"] == "Garden")
            .unwrap();
        let project = dispatch(json!({"path": garden["path"]})).unwrap();
        choose(&path(&project)).unwrap();

        let parents = project["parents"].as_array().unwrap();
        assert_eq!(parents.last().unwrap()["path"], places[0]["path"]);
        for parent in parents {
            assert!(choose(&path(parent)).is_err(), "{parent}");
        }
        let drive = &parents[0]["path"];
        assert!(places
            .iter()
            .any(|place| place["kind"] == "drive" && place["path"] == *drive));
        let drive = dispatch(json!({"path": drive, "limit": 1})).unwrap();
        assert_eq!(drive["parents"], json!([]));
        return;
    }

    // On Windows a person can also have set `HOME` to a folder beside the profile.
    for beside in [false, true] {
        if beside && cfg!(unix) {
            continue;
        }
        let scratch = ScratchDir::new("browse-without-home");
        let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
        fs::create_dir_all(profile(scratch.path()).join("Garden")).unwrap();
        child.args(["--exact", TEST]).env(ROOT, scratch.path());
        if beside {
            child.env("HOME", scratch.path().join("shell-home"));
        } else {
            child.env_remove("HOME");
        }
        let output = child.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "beside={beside}: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    fn fixture() -> (tempfile::TempDir, Browse, PathBuf) {
        let scratch = tempfile::Builder::new()
            .prefix("folder-browse-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let root = scratch.path().canonicalize().unwrap();
        let home = root.join("Home");
        fs::create_dir(&home).unwrap();
        let mounts = Mounts::fixture(root.clone(), Some(home.join("Remote")));
        (scratch, Browse { mounts, home }, root)
    }

    fn call(browse: &Browse, params: Value) -> Result<Value, ManagerOpError> {
        browse.run(Request::parse(&params)?)
    }

    #[test]
    fn folder_browse_refuses_closed_request_and_unsafe_or_unavailable_paths() {
        let (_scratch, browse, _) = fixture();
        let home = &browse.home;
        fs::write(home.join("Note.txt"), b"not a folder").unwrap();
        fs::create_dir_all(home.join("Library/Keychains/Child")).unwrap();
        fs::create_dir_all(home.join("Private.key/Child")).unwrap();
        fs::create_dir_all(home.join(".hidden/Child")).unwrap();
        fs::create_dir_all(home.join("Remote/Child")).unwrap();
        symlink(home.join("Remote"), home.join("Remote alias")).unwrap();
        for (params, code) in [
            (json!({"harness":"fed-app:sample"}), "invalid_params"),
            (json!({"limit":0}), "invalid_params"),
            (json!({"limit":501}), "invalid_params"),
            (json!({"limit":1.5}), "invalid_params"),
            (json!({"path":null}), "invalid_params"),
            (json!({"path":"relative"}), "path_not_absolute"),
            (
                json!({"path":home.join("Library/Keychains/Child")}),
                "path_denied",
            ),
            (
                json!({"path":home.join("Private.key/Child")}),
                "path_denied",
            ),
            (json!({"path":home.join(".hidden/Child")}), "path_denied"),
            (json!({"path":home.join("Remote/Child")}), "path_denied"),
            (
                json!({"path":home.join("Remote alias/Missing")}),
                "path_denied",
            ),
            (json!({"path":home.join("../Home")}), "path_denied"),
            (json!({"path":home.join("Missing")}), "folder_missing"),
            (
                json!({"path":home.join("Note.txt/Child")}),
                "folder_missing",
            ),
            (json!({"path":home.join("Note.txt")}), "not_a_folder"),
            (json!({"path":home,"cursor":"?"}), "cursor_invalid"),
            (json!({"path":home,"cursor":"Li4"}), "cursor_invalid"),
            (json!({"cursor":"QQ"}), "cursor_invalid"),
        ] {
            assert_eq!(
                call(&browse, params.clone()).unwrap_err().code,
                code,
                "{params}"
            );
        }
    }

    #[test]
    fn folder_browse_paginates_folders_and_names_links_without_opening_them() {
        let (_scratch, browse, root) = fixture();
        let projects = browse.home.join("Projects");
        for leaf in ["Zulu", "alpha", ".hidden"] {
            fs::create_dir_all(projects.join(leaf)).unwrap();
        }
        let keychains = browse.home.join("Library/Keychains");
        let remote = browse.home.join("Remote");
        fs::create_dir_all(&keychains).unwrap();
        fs::create_dir(&remote).unwrap();
        fs::write(projects.join("file.txt"), b"not a folder").unwrap();
        let fifo = std::ffi::CString::new(projects.join("Pipe").as_os_str().as_bytes()).unwrap();
        // SAFETY: the name is null-terminated and points inside the scratch folder.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        symlink("Zulu", projects.join("Link")).unwrap();
        symlink(&keychains, projects.join("Protected link")).unwrap();
        symlink(&remote, projects.join("Remote link")).unwrap();
        symlink(".hidden", projects.join("Hidden link")).unwrap();
        symlink("file.txt", projects.join("File link")).unwrap();

        let first = call(&browse, json!({"path":projects,"limit":2})).unwrap();
        assert_eq!(first["name"], "Projects");
        assert_eq!(first["parents"][0]["path"], json!(root));
        assert_eq!(
            first["parents"][1],
            json!({"name":"Home","path":browse.home})
        );
        assert_eq!(first["total"], 3);
        assert_eq!(
            first["folders"],
            json!([
                {"name":"alpha", "path":projects.join("alpha")},
                {"name":"Link", "path":projects.join("Link"), "link_target":{"name":"Zulu","path":projects.join("Zulu")}}
            ])
        );
        let second = call(
            &browse,
            json!({"path":projects,"cursor":first["next_cursor"],"limit":2}),
        )
        .unwrap();
        assert_eq!(second["total"], 3);
        assert_eq!(
            second["folders"],
            json!([{"name":"Zulu","path":projects.join("Zulu")}])
        );
        assert!(second.get("next_cursor").is_none());
        let root_page = call(&browse, json!({"path":root})).unwrap();
        assert_eq!(root_page["parents"], json!([]));
        let link_page = call(&browse, json!({"path":projects.join("Link")})).unwrap();
        assert_eq!(link_page["path"], json!(projects.join("Zulu")));
        assert_eq!(link_page["name"], "Zulu");
    }

    #[test]
    fn folder_browse_rechecks_a_retargeted_path_on_the_next_page() {
        let (_scratch, browse, _) = fixture();
        let projects = browse.home.join("Projects");
        let alias = browse.home.join("Alias");
        fs::create_dir_all(projects.join("Alpha")).unwrap();
        fs::create_dir(projects.join("Zulu")).unwrap();
        fs::create_dir_all(browse.home.join("Remote/DontShow")).unwrap();
        symlink(projects, &alias).unwrap();
        let first = call(&browse, json!({"path":alias,"limit":1})).unwrap();
        assert!(first["next_cursor"].is_string());
        fs::remove_file(&alias).unwrap();
        symlink(browse.home.join("Remote"), &alias).unwrap();
        let second = call(
            &browse,
            json!({"path":alias,"cursor":first["next_cursor"],"limit":1}),
        )
        .unwrap_err();
        assert_eq!(second.code, "path_denied");
    }

    #[test]
    fn folder_browse_resolves_protected_roots_twice_per_call_not_per_child() {
        use crate::operator_file::BROWSE_POLICY_RESOLUTIONS;

        let (_scratch, browse, _) = fixture();
        let projects = browse.home.join("Projects");
        for i in 0..32 {
            fs::create_dir_all(projects.join(format!("project-{i:02}"))).unwrap();
        }

        let count = BROWSE_POLICY_RESOLUTIONS.get();
        Denylist::snapshot(&browse.home).unwrap();
        let protected_roots = BROWSE_POLICY_RESOLUTIONS.get() - count;
        assert!(protected_roots > 0);

        let count = BROWSE_POLICY_RESOLUTIONS.get();
        let first = call(&browse, json!({"path":projects,"limit":16})).unwrap();
        assert_eq!(BROWSE_POLICY_RESOLUTIONS.get() - count, 2 * protected_roots);
        assert_eq!(first["total"], 32);
        assert_eq!(first["folders"][15]["name"], "project-15");

        let count = BROWSE_POLICY_RESOLUTIONS.get();
        let last = call(
            &browse,
            json!({"path":projects,"limit":16,"cursor":first["next_cursor"]}),
        )
        .unwrap();
        assert_eq!(BROWSE_POLICY_RESOLUTIONS.get() - count, 2 * protected_roots);
        assert_eq!(last["total"], 32);
        assert_eq!(last["folders"][0]["name"], "project-16");
        assert!(last.get("next_cursor").is_none());
    }

    #[test]
    fn folder_browse_refuses_a_protected_root_retargeted_during_the_scan() {
        let (_scratch, browse, _) = fixture();
        let projects = browse.home.join("Projects");
        let candidate = projects.join("Candidate");
        fs::create_dir_all(&candidate).unwrap();
        let params = json!({"path":projects});
        let error = browse
            .run_with_enumeration_hook(Request::parse(&params).unwrap(), || {
                symlink(&candidate, browse.home.join(".ssh")).unwrap();
            })
            .unwrap_err();
        assert_eq!(error.code, "path_denied");
        // A new call checks the now-protected directory against the new policy.
        assert_eq!(call(&browse, params).unwrap()["total"], 0);
    }

    #[test]
    fn folder_browse_refuses_a_returned_link_retargeted_during_the_scan() {
        let (_scratch, browse, _) = fixture();
        let projects = browse.home.join("Projects");
        let first = browse.home.join("Before");
        let second = browse.home.join("After");
        for dir in [&projects, &first, &second] {
            fs::create_dir(dir).unwrap();
        }
        let link = projects.join("Link");
        symlink(first, &link).unwrap();
        let params = json!({"path":projects});
        let error = browse
            .run_with_enumeration_hook(Request::parse(&params).unwrap(), || {
                fs::remove_file(&link).unwrap();
                symlink(second, &link).unwrap();
            })
            .unwrap_err();
        assert_eq!(error.code, "path_denied");
    }
}
