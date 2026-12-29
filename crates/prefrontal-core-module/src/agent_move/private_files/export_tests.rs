use super::*;
use std::fs::File;

#[test]
fn limits_are_inclusive_and_checked_before_reading() {
    let temp = prefrontal_core_store::ScratchDir::new("move-file-limits");
    let path = temp.join("big");
    let big = File::create(&path).unwrap();
    big.set_len(PRIVATE_FILE_BYTES + 1).unwrap();
    let dir = Directory::open(&temp).unwrap();
    assert!(collect(&dir, |_| panic!("over-limit read"))
        .unwrap()
        .is_none());
    big.set_len(PRIVATE_FILE_BYTES).unwrap();
    assert!(Inventory::default().scan(&dir, "").unwrap());
    drop(big);
    std::fs::remove_file(path).unwrap();
    for i in 0..PRIVATE_FILE_COUNT {
        File::create(temp.join(i.to_string())).unwrap();
    }
    assert_eq!(read(&dir).unwrap().unwrap().rows.len(), PRIVATE_FILE_COUNT);
    File::create(temp.join("over")).unwrap();
    assert!(collect(&dir, |_| panic!("over-limit read"))
        .unwrap()
        .is_none());
}

#[cfg(unix)]
#[test]
fn skips_links_and_a_file_changed_or_removed_during_the_read() {
    use std::fs::OpenOptions;
    use std::os::unix::fs::symlink;
    let temp = prefrontal_core_store::ScratchDir::new("move-changing-files");
    let workspace = temp.join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(temp.join("outside"), b"not here").unwrap();
    for path in ["keep", "changed", "removed"] {
        std::fs::write(workspace.join(path), b"inside").unwrap();
    }
    symlink("keep", workspace.join("inside-link")).unwrap();
    symlink("../outside", workspace.join("outside-link")).unwrap();
    let dir = Directory::open(&workspace).unwrap();
    let result = collect(&dir, |path| match path {
        "changed" => OpenOptions::new()
            .append(true)
            .open(workspace.join(path))
            .unwrap()
            .set_len(0)
            .unwrap(),
        "removed" => std::fs::remove_file(workspace.join(path)).unwrap(),
        _ => (),
    })
    .unwrap()
    .unwrap();
    assert_eq!(
        result
            .rows
            .into_iter()
            .map(|row| row.path)
            .collect::<Vec<_>>(),
        ["keep"]
    );
    assert_eq!(result.omissions.count, 4);
    assert!(result.omissions.names.contains(&"outside-link".to_owned()));
}
