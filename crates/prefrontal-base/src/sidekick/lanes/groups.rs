//! Cutting a handoff's review-eligible files into review groups.

/// Cut `files` (path, `est_tokens`), already in path order, into contiguous
/// groups. Each group is filled up to `budget`, never splitting a file; a file
/// above `budget` is a group of its own. When that gives more than
/// `max_groups` groups, the files are instead cut into exactly `max_groups`
/// contiguous groups whose largest token total is as small as possible, so a
/// group may then hold several files above the budget. Any group above the
/// budget is paged by its review session.
pub fn cut_groups(files: &[(String, u64)], budget: u64, max_groups: usize) -> Vec<Vec<String>> {
    if files.is_empty() {
        return Vec::new();
    }
    let max_groups = max_groups.max(1);
    let greedy = fill_to_budget(files, budget);
    if greedy.len() <= max_groups {
        return names(files, &greedy);
    }
    names(files, &balanced(files, max_groups))
}

/// Index ranges of groups filled up to `budget`.
pub(super) fn fill_to_budget(files: &[(String, u64)], budget: u64) -> Vec<std::ops::Range<usize>> {
    let mut groups = Vec::new();
    let mut start = 0;
    let mut total = 0u64;
    for (i, (_, tokens)) in files.iter().enumerate() {
        let oversized = *tokens > budget;
        if i > start && (oversized || total.saturating_add(*tokens) > budget) {
            groups.push(start..i);
            start = i;
            total = 0;
        }
        total = total.saturating_add(*tokens);
        if oversized {
            groups.push(start..i + 1);
            start = i + 1;
            total = 0;
        }
    }
    if start < files.len() {
        groups.push(start..files.len());
    }
    groups
}

/// Exactly `count` contiguous groups (fewer only when there are fewer files)
/// whose largest token total is the smallest possible.
fn balanced(files: &[(String, u64)], count: usize) -> Vec<std::ops::Range<usize>> {
    let tokens = files.iter().map(|(_, t)| *t).collect::<Vec<_>>();
    let mut low = tokens.iter().copied().max().unwrap_or(0);
    let mut high = tokens.iter().copied().fold(0u64, u64::saturating_add);
    while low < high {
        let mid = low + (high - low) / 2;
        if pack(&tokens, mid).len() <= count {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    let mut groups = pack(&tokens, low);
    // Packing at the smallest feasible capacity may use fewer groups than
    // allowed; splitting a group never raises the largest total, so split the
    // heaviest multi-file groups until the count is reached.
    while groups.len() < count.min(files.len()) {
        let Some(at) = (0..groups.len())
            .filter(|i| groups[*i].len() > 1)
            .max_by_key(|i| {
                (
                    groups[*i].clone().map(|f| tokens[f]).sum::<u64>(),
                    std::cmp::Reverse(*i),
                )
            })
        else {
            break;
        };
        let range = groups[at].clone();
        let total = range.clone().map(|f| tokens[f]).sum::<u64>();
        let mut split = range.start + 1;
        let mut left = tokens[range.start];
        while split < range.end - 1 && left.saturating_mul(2) < total {
            left += tokens[split];
            split += 1;
        }
        groups.splice(at..=at, [range.start..split, split..range.end]);
    }
    groups
}

fn pack(tokens: &[u64], capacity: u64) -> Vec<std::ops::Range<usize>> {
    let mut groups = Vec::new();
    let mut start = 0;
    let mut total = 0u64;
    for (i, t) in tokens.iter().enumerate() {
        if i > start && total.saturating_add(*t) > capacity {
            groups.push(start..i);
            start = i;
            total = 0;
        }
        total = total.saturating_add(*t);
    }
    if start < tokens.len() {
        groups.push(start..tokens.len());
    }
    groups
}

fn names(files: &[(String, u64)], groups: &[std::ops::Range<usize>]) -> Vec<Vec<String>> {
    groups
        .iter()
        .map(|range| {
            files[range.clone()]
                .iter()
                .map(|(p, _)| p.clone())
                .collect()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(tokens: &[u64]) -> Vec<(String, u64)> {
        tokens
            .iter()
            .enumerate()
            .map(|(i, t)| (format!("f{i:02}"), *t))
            .collect()
    }

    fn sizes(f: &[(String, u64)], groups: &[Vec<String>]) -> Vec<u64> {
        groups
            .iter()
            .map(|g| {
                g.iter()
                    .map(|p| f.iter().find(|(q, _)| q == p).unwrap().1)
                    .sum()
            })
            .collect()
    }

    #[test]
    fn groups_fill_to_the_budget_in_path_order() {
        let f = files(&[40, 30, 50, 10, 60]);
        let groups = cut_groups(&f, 100, 8);
        assert_eq!(sizes(&f, &groups), vec![70, 60, 60]);
    }

    #[test]
    fn a_file_above_the_budget_is_its_own_group() {
        let f = files(&[10, 250, 20]);
        let groups = cut_groups(&f, 100, 8);
        assert_eq!(groups, vec![vec!["f00"], vec!["f01"], vec!["f02"]]);
    }

    #[test]
    fn more_than_n_greedy_groups_become_n_balanced_groups() {
        let f = files(&[90, 90, 90, 90, 90, 90, 10, 10]);
        let groups = cut_groups(&f, 100, 3);
        assert_eq!(groups.len(), 3);
        assert_eq!(sizes(&f, &groups), vec![180, 180, 200]);
        let flat = groups.concat();
        assert_eq!(flat, f.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>());
    }

    #[test]
    fn n_plus_one_oversized_files_give_n_groups() {
        let f = files(&[300, 300, 300, 300]);
        let groups = cut_groups(&f, 100, 3);
        assert_eq!(groups.len(), 3);
        assert_eq!(groups.concat().len(), 4);
    }
}
