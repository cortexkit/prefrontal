use super::*;

#[test]
fn windows_paths_are_rejected_without_writing_anything() {
    for path in [
        "../escape",
        "/absolute",
        "//host/share/file",
        "C:drive",
        "C:/drive",
        "local/../escape",
        "CON",
        "path/con.txt",
        "NUL .txt",
        "LPT².log",
        "COM9",
        "CONIN$",
        "bad:stream",
        "back\\slash",
        "trailing.",
        " trailing ",
        "null\0",
        "two//slashes",
    ] {
        assert!(!valid_path(path, true), "{path:?}");
    }
    for path in [
        "picture.png",
        "scripts/run.sh",
        "a/b/c",
        "CONcert.doc",
        "π/ü",
    ] {
        assert!(valid_path(path, true), "{path:?}");
    }
    assert!(valid_path("note:today", false));
}

#[test]
fn restart_finishes_either_rename_without_overwriting() {
    for performed in 0..=2 {
        let temp = prefrontal_core_store::ScratchDir::new("move-renames");
        let dir = Directory::open(&temp).unwrap();
        std::fs::create_dir(temp.join("workspace")).unwrap();
        std::fs::create_dir(temp.join(".arriving-cut")).unwrap();
        std::fs::write(temp.join("workspace/old"), b"source").unwrap();
        std::fs::write(temp.join(".arriving-cut/new"), b"incoming").unwrap();
        let workspace = OsStr::new("workspace");
        let arriving = OsStr::new(".arriving-cut");
        let backup = "workspace-1970-01-01";
        if performed >= 1 {
            dir.rename(workspace, backup.as_ref()).unwrap();
        }
        if performed == 2 {
            dir.rename(arriving, workspace).unwrap();
        }
        finish_renames(&dir, arriving, Some(backup)).unwrap();
        assert_eq!(
            std::fs::read(temp.join("workspace/new")).unwrap(),
            b"incoming"
        );
        assert_eq!(
            std::fs::read(temp.join(backup).join("old")).unwrap(),
            b"source"
        );
        assert!(!dir.exists(arriving).unwrap());
    }
}
