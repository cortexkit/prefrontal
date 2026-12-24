use std::fs::File;
use std::path::{Path, PathBuf};

pub(super) struct FencedRead {
    checkout: File,
    relative: PathBuf,
}

impl FencedRead {
    pub(super) fn new(root: &Path, value: &str) -> Result<Self, String> {
        let checkout = crate::internal_docs::open_root(root).map_err(|e| e.to_string())?;
        let (root, path) = super::fenced_path(root, value)?;
        let relative = path.strip_prefix(root).map_err(|e| e.to_string())?;
        Ok(Self {
            checkout,
            relative: relative.to_owned(),
        })
    }

    pub(super) fn open(self) -> Result<File, String> {
        let file = crate::internal_docs::open_relative_file(&self.checkout, &self.relative)
            .map_err(|e| e.to_string())?;
        if !file.metadata().map_err(|e| e.to_string())?.is_file() {
            return Err(
                "This path is a directory, device or pipe; the reader opens only regular files."
                    .into(),
            );
        }
        Ok(file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_refuses_a_symlink_substituted_after_its_path_check() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-fenced-reader");
        let root = scratch.path().join("checkout");
        let directory = root.join("evidence");
        let path = directory.join("plan.json");
        let outside = scratch.path().join("outside");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(&path, "{}").unwrap();
        std::fs::write(outside.join("plan.json"), "{}").unwrap();
        assert!(FencedRead::new(&root, "evidence/plan.json")
            .unwrap()
            .open()
            .is_ok());

        let leaf = FencedRead::new(&root, "evidence/plan.json").unwrap();
        std::fs::remove_file(&path).unwrap();
        #[cfg(unix)]
        let link = std::os::unix::fs::symlink(outside.join("plan.json"), &path);
        #[cfg(windows)]
        let link = std::os::windows::fs::symlink_file(outside.join("plan.json"), &path);
        match link {
            Ok(()) => {
                assert!(leaf.open().is_err());
                std::fs::remove_file(&path).unwrap();
            }
            #[cfg(windows)]
            Err(error)
                if error.raw_os_error()
                    == Some(windows_sys::Win32::Foundation::ERROR_PRIVILEGE_NOT_HELD as i32) => {}
            Err(error) => panic!("could not create fixture symlink: {error}"),
        }

        std::fs::write(&path, "{}").unwrap();
        let ancestor = FencedRead::new(&root, "evidence/plan.json").unwrap();
        std::fs::rename(&directory, root.join("previous")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, &directory).unwrap();
        #[cfg(windows)]
        crate::worktree::hydration_fs::windows::junction_for_test(&outside, &directory);
        assert!(ancestor.open().is_err());
    }
}
