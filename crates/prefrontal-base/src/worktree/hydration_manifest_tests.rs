use super::*;

#[test]
fn stored_hydration_manifest_maps_all_path_keys_but_preserves_digests_and_link_bytes() {
    let old = ".cortexkit/alfonso/brief.md";
    let new = ".cortexkit/prefrontal/brief.md";
    let mut manifest = HydrationManifest::default();
    manifest.roots.insert(".cortexkit/alfonso".into());
    manifest.files.insert(old.into(), "fingerprint".into());
    manifest.content_digests.insert(old.into(), "sha256".into());
    manifest
        .link_targets
        .insert(old.into(), old.as_bytes().to_vec());
    manifest.fallback_hidden_files.insert(old.into());
    translate_hydration_manifest(&mut manifest);
    assert!(manifest.roots.contains(".cortexkit/prefrontal"));
    assert_eq!(manifest.files.get(new).unwrap(), "fingerprint");
    assert_eq!(manifest.content_digests.get(new).unwrap(), "sha256");
    assert_eq!(manifest.link_targets.get(new).unwrap(), old.as_bytes());
    assert!(manifest.fallback_hidden_files.contains(new));
    assert!(!manifest.files.contains_key(old));
}

#[test]
fn native_nested_hydration_path_is_stored_and_ignored_as_a_git_key() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = scratch.path();
    let checkout = root.to_str().unwrap();
    git(checkout, &["init", "-q"]).unwrap();

    let directory = Path::new(".cortexkit").join("prefrontal").join("drafts");
    let native = directory.join("hydrated.md");
    let key = ".cortexkit/prefrontal/drafts/hydrated.md";
    std::fs::create_dir_all(root.join(directory)).unwrap();
    std::fs::write(root.join(&native), b"launch context").unwrap();
    record_hydrated_files(checkout, &[native.to_str().unwrap().to_owned()]).unwrap();

    let bytes = std::fs::read(hydration_manifest_path(checkout)).unwrap();
    let stored: HydrationManifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        stored.files.keys().map(String::as_str).collect::<Vec<_>>(),
        [key]
    );
    assert!(is_git_ignored(checkout, key).unwrap());
    assert!(git(checkout, &["status", "--porcelain"])
        .unwrap()
        .is_empty());
}
