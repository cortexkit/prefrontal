use super::{admin, clean_tree, clone_tree, package_sets, tree_stamp, InstallReceipt, TreeFacts};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(super) enum Staged {
    Complete(BTreeMap<PathBuf, TreeFacts>, tree_stamp::Stamp),
    Unavailable,
    Refused(String),
}

pub(super) fn stage(
    root: &Path,
    candidate: &Path,
    temp: &Path,
    receipt: &InstallReceipt,
    finished_worker: bool,
) -> Result<Staged, String> {
    let mut paths: Vec<_> = receipt
        .directories
        .iter()
        .map(|dir| dir.path.clone())
        .collect();
    paths.sort_unstable();
    let expected = if finished_worker {
        match package_sets::required_stamp(receipt) {
            Ok(digest) => Some(digest),
            Err(reason) => return Ok(Staged::Refused(reason)),
        }
    } else {
        None
    };

    // APFS clonefile resets directory mtimes. Check the original before cloning;
    // on Linux and Windows only the test backend can clone a whole package tree.
    #[cfg(any(test, feature = "test-support"))]
    let copying_backend = super::TEST_CLONE.with(std::cell::Cell::get).is_some();
    #[cfg(not(any(test, feature = "test-support")))]
    let copying_backend = false;
    if let Some(expected) = expected.filter(|_| cfg!(target_os = "macos") || copying_backend) {
        let mut stamp = tree_stamp::Stamp::default();
        let result = clean_tree::stamp_tree(candidate, &paths, &mut stamp).and_then(|_| {
            clean_tree::check_stamp(
                expected,
                stamp.digest(),
                candidate,
                &admin(candidate)?,
                &paths,
            )
        });
        if let Err(reason) = result {
            return Ok(Staged::Refused(reason));
        }
    }

    for path in &paths {
        super::super::refuse_tracked_hydration_directory(candidate, path)?;
        super::super::refuse_tracked_hydration_directory(root, path)?;
        let staged = temp.join(path);
        std::fs::create_dir_all(staged.parent().unwrap()).map_err(|e| e.to_string())?;
        if !clone_tree(&candidate.join(path), &staged)? {
            return Ok(Staged::Unavailable);
        }
    }

    // Use the staged walk that counts bytes to make the destination's receipt.
    let mut stamp = tree_stamp::Stamp::writing(&admin(root)?).map_err(|e| e.to_string())?;
    let facts = match clean_tree::stamp_tree(temp, &paths, &mut stamp) {
        Ok(facts) => facts,
        Err(reason) => return Ok(Staged::Refused(reason)),
    };
    Ok(Staged::Complete(facts, stamp))
}
