use prefrontal_core::work_graph::types::MintFenceWait;
use std::collections::{BTreeMap, BTreeSet};

fn longest_chain(waits: &[MintFenceWait]) -> usize {
    let slices = waits
        .iter()
        .flat_map(|wait| [wait.earlier, wait.later])
        .collect::<BTreeSet<_>>();
    let mut lengths = BTreeMap::new();
    // Mint only adds edges from earlier to later ordinals. Redundant transitive
    // edges do not make the chain longer than the number of slices it visits.
    for slice in slices {
        let length = waits
            .iter()
            .filter(|wait| wait.later == slice)
            .filter_map(|wait| lengths.get(&wait.earlier))
            .map(|length| length + 1)
            .max()
            .unwrap_or(1);
        lengths.insert(slice, length);
    }
    lengths.values().copied().max().unwrap_or(0)
}

fn slice_labels(slices: &BTreeSet<usize>) -> String {
    let slices = slices.iter().copied().collect::<Vec<_>>();
    let mut labels = Vec::new();
    let mut start = 0;
    while start < slices.len() {
        let mut end = start;
        while end + 1 < slices.len() && slices[end + 1] == slices[end] + 1 {
            end += 1;
        }
        if end > start {
            labels.push(format!("s{}-s{}", slices[start], slices[end]));
        } else {
            labels.push(format!("s{}", slices[start]));
        }
        start = end + 1;
    }
    match labels.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
        Some((last, _)) => last.clone(),
        None => String::new(),
    }
}

pub fn fence_wait_summaries(waits: &[MintFenceWait]) -> Vec<String> {
    let mut groups = BTreeMap::<Vec<String>, Vec<MintFenceWait>>::new();
    for wait in waits {
        let mut paths = wait.shared_paths.clone();
        paths.sort();
        paths.dedup();
        groups.entry(paths).or_default().push(wait.clone());
    }
    groups
        .into_iter()
        .map(|(paths, waits)| {
            let path = match paths.len() {
                0 => String::new(),
                1 => paths[0].clone(),
                n => format!("{} and {} more paths", paths[0], n - 1),
            };
            let slices = waits
                .iter()
                .flat_map(|wait| [wait.earlier, wait.later])
                .collect::<BTreeSet<_>>();
            if longest_chain(&waits) == slices.len() {
                format!(
                    "Mint ordered {} one after another because their fences all include {path}. The plan did not order them.",
                    slice_labels(&slices)
                )
            } else {
                format!(
                    "Mint added {} waits between {} slices because their fences share {path}. The plan did not order them.",
                    waits.len(), slices.len()
                )
            }
        })
        .collect()
}

pub fn mint_wait_notice(waits: &[MintFenceWait], slice_count: usize) -> Option<String> {
    if waits.is_empty() {
        return None;
    }
    let longest = longest_chain(waits);
    Some(if longest == slice_count {
        "Every slice waits on the one before it, so this campaign runs one slice at a time.".into()
    } else {
        format!(
            "Mint added {} waits where slice fences overlap; the longest chain is {longest} slices.",
            waits.len()
        )
    })
}
