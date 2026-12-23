use std::{
    collections::{BTreeSet, HashMap, HashSet},
    ops::Bound::{Included, Unbounded},
};

/// Path lookups over the recursive `ls-tree --name-only` output for one brief.
/// Keys borrow the listing, including its original spelling of quoted paths.
#[derive(Default)]
pub(super) struct CommittedTree<'tree> {
    paths: BTreeSet<&'tree str>,
    directories: HashSet<&'tree str>,
    nested_directories: HashSet<&'tree str>,
    by_suffix: HashMap<&'tree str, Vec<&'tree str>>,
    pub(super) top_level: BTreeSet<&'tree str>,
}

impl<'tree> CommittedTree<'tree> {
    pub(super) fn new(listing: &'tree str) -> Self {
        let mut tree = Self::default();
        for path in listing.lines() {
            if !tree.paths.insert(path) {
                continue;
            }
            #[cfg(test)]
            super::tests::record_indexed_path();
            tree.top_level.insert(path.split('/').next().unwrap());
            for suffix in std::iter::once(path).chain(after_slashes(path)) {
                tree.by_suffix.entry(suffix).or_default().push(path);
            }
            for (end, _) in path.match_indices('/') {
                let directory = &path[..end];
                if tree.directories.insert(directory) {
                    tree.nested_directories.extend(after_slashes(directory));
                }
            }
        }
        tree
    }

    pub(super) fn contains_file(&self, path: &str) -> bool {
        self.paths.contains(path)
    }

    pub(super) fn contains_directory(&self, path: &str) -> bool {
        self.directories.contains(path)
    }

    pub(super) fn contains_nested_directory(&self, path: &str) -> bool {
        self.nested_directories.contains(path)
    }

    pub(super) fn directories(&self) -> impl Iterator<Item = &'tree str> + '_ {
        self.directories.iter().copied()
    }

    pub(super) fn files_with_suffix(&self, suffix: &str) -> &[&'tree str] {
        self.by_suffix.get(suffix).map_or(&[], Vec::as_slice)
    }

    pub(super) fn files_with_prefix<'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = &'tree str> + 'a {
        self.paths
            .range::<str, _>((Included(prefix), Unbounded))
            .copied()
            .take_while(move |entry| entry.starts_with(prefix))
    }
}

fn after_slashes(path: &str) -> impl Iterator<Item = &str> {
    path.match_indices('/').map(|(at, _)| &path[at + 1..])
}
