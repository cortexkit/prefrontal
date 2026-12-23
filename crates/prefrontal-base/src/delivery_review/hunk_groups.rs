use std::collections::HashMap;
use std::fmt::Write;

use super::{indent_hunks, DiffFile};

const PATH_LIST_BYTES: usize = 4 * 1024;

#[derive(Default)]
pub(super) struct GroupedHunks<'a> {
    pub(super) unique: Vec<&'a str>,
    pub(super) shared: String,
}

struct Group<'a> {
    body: &'a str,
    owner: usize,
    files: Vec<&'a DiffFile>,
}

/// Group one tier at a time. Charge each group to its first member in admission
/// order, so its body is present whenever any member's full file is admitted.
pub(super) fn group_tier<'a>(
    files: impl IntoIterator<Item = (&'a DiffFile, &'a [&'a str])>,
) -> Vec<GroupedHunks<'a>> {
    let mut groups = Vec::<Group<'a>>::new();
    let mut by_body = HashMap::new();
    let members: Vec<Vec<_>> = files
        .into_iter()
        .enumerate()
        .map(|(index, (file, hunks))| {
            let mut occurrences = HashMap::<&str, usize>::new();
            hunks
                .iter()
                .map(|&hunk| {
                    let group = hunk.split_once('\n').map(|(_, body)| {
                        // Keep two occurrences in one file distinct; only matching
                        // occurrences in different files can share a rendered body.
                        let occurrence = occurrences.entry(body).or_default();
                        let id = *by_body.entry((body, *occurrence)).or_insert_with(|| {
                            groups.push(Group {
                                body,
                                owner: index,
                                files: Vec::new(),
                            });
                            groups.len() - 1
                        });
                        *occurrence += 1;
                        groups[id].files.push(file);
                        id
                    });
                    (hunk, group)
                })
                .collect()
        })
        .collect();
    members
        .into_iter()
        .enumerate()
        .map(|(index, hunks)| {
            let mut row = GroupedHunks::default();
            for (hunk, group) in hunks {
                match group.map(|id| &groups[id]) {
                    Some(group) if group.files.len() > 1 => {
                        if index == group.owner {
                            group.append_to(&mut row.shared);
                        }
                    }
                    _ => row.unique.push(hunk),
                }
            }
            row
        })
        .collect()
}

impl Group<'_> {
    fn append_to(&self, out: &mut String) {
        let _ = write!(out, "  Same change in {} files:", self.files.len());
        let start = out.len();
        let mut shown = 0;
        for file in &self.files {
            let path = file.display_path();
            let path = if path.contains(',') || path.chars().any(char::is_control) {
                serde_json::json!(path).to_string().into()
            } else {
                path
            };
            let separator = if shown == 0 { " " } else { ", " };
            if out.len() - start + separator.len() + path.len() > PATH_LIST_BYTES {
                continue;
            }
            out.push_str(separator);
            out.push_str(&path);
            shown += 1;
        }
        if shown < self.files.len() {
            let _ = write!(out, " … (+{})", self.files.len() - shown);
        }
        let _ = writeln!(out, "\n{}", indent_hunks(self.body));
    }
}
