use std::cmp::Reverse;
use std::collections::BTreeSet;

use serde_json::{json, Value};

use super::severity_rank;

/// Shrink a reply to `budget`, starting with samples from the least severe findings.
/// Once no sample is left anywhere, drop findings from the tail in reply order.
pub fn fit_reply(reply: &mut Value, budget: usize) -> bool {
    fit_reply_with(reply, budget, |value| {
        serde_json::to_vec(value).map_or(0, |bytes| bytes.len())
    })
}

fn fit_reply_with(
    reply: &mut Value,
    budget: usize,
    mut measure: impl FnMut(&Value) -> usize,
) -> bool {
    let mut size = measure(reply);
    if size <= budget {
        return true;
    }
    let previous = reply.get("omitted").cloned().unwrap_or_default();
    let mut omitted = previous["count"].as_u64().unwrap_or_default();
    let mut checks: BTreeSet<String> = previous["checks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|check| check.as_str().map(str::to_owned))
        .collect();
    let Some(findings) = reply.get_mut("findings").and_then(Value::as_array_mut) else {
        return false;
    };

    let mut removals = sample_removals(findings, &mut measure);
    let count = removal_prefix_len(&mut removals, size - budget);
    let mut removed = vec![false; removals.len()];
    for sample in &removals[..count] {
        removed[sample.index] = true;
        size -= sample.bytes_saved();
    }
    let mut removed = removed.into_iter();
    for finding in findings.iter_mut() {
        if let Some(samples) = finding.get_mut("samples").and_then(Value::as_array_mut) {
            samples.retain(|_| !removed.next().expect("each sample has a removal entry"));
        }
    }

    while size > budget {
        let Some(finding) = findings.pop() else {
            break;
        };
        size -= measure(&finding) + usize::from(!findings.is_empty());
        if omitted == 0 {
            size += r#","omitted":{"checks":[],"count":0}"#.len();
        }
        let digits = omitted.to_string().len();
        omitted += 1;
        size += omitted.to_string().len() - digits;
        if let Some(check) = finding["check"].as_str() {
            let comma = usize::from(!checks.is_empty());
            if checks.insert(check.to_owned()) {
                size += comma + measure(&json!(check));
            }
        }
    }
    if omitted != 0 {
        reply["omitted"] = json!({"count": omitted, "checks": checks});
    }
    size <= budget
}

struct SampleRemoval {
    index: usize,
    severity: u8,
    bytes: usize,
    last: bool,
}

impl SampleRemoval {
    fn priority(&self) -> (Reverse<u8>, bool, Reverse<usize>, Reverse<usize>) {
        (
            Reverse(self.severity),
            self.last,
            Reverse(self.bytes),
            Reverse(self.index),
        )
    }

    fn bytes_saved(&self) -> usize {
        // Every removal except the last saves an array comma too.
        self.bytes + usize::from(!self.last)
    }
}

fn sample_removals(
    findings: &[Value],
    measure: &mut impl FnMut(&Value) -> usize,
) -> Vec<SampleRemoval> {
    let mut removals = Vec::new();
    for finding in findings {
        let Some(samples) = finding.get("samples").and_then(Value::as_array) else {
            continue;
        };
        let start = removals.len();
        removals.extend(
            samples
                .iter()
                .enumerate()
                .map(|(index, sample)| SampleRemoval {
                    index: start + index,
                    severity: severity_rank(finding),
                    bytes: measure(sample),
                    last: false,
                }),
        );
        // Keep the smallest sample in each finding until all peers have just one.
        if let Some(last) = removals[start..]
            .iter_mut()
            .min_by_key(|sample| sample.bytes)
        {
            last.last = true;
        }
    }
    removals
}

/// Partition out the shortest prefix in removal priority that frees `excess` bytes.
/// The prefix itself need not be sorted: the reply retains the original sample
/// order. Partitioning only the half that contains the cutoff keeps this linear.
fn removal_prefix_len(mut removals: &mut [SampleRemoval], mut excess: usize) -> usize {
    if removals
        .iter()
        .map(SampleRemoval::bytes_saved)
        .sum::<usize>()
        <= excess
    {
        return removals.len();
    }
    let mut count = 0;
    while removals.len() > 1 {
        let half = removals.len() / 2;
        removals.select_nth_unstable_by_key(half - 1, SampleRemoval::priority);
        let (first, rest) = removals.split_at_mut(half);
        let saved = first.iter().map(SampleRemoval::bytes_saved).sum::<usize>();
        match saved.cmp(&excess) {
            std::cmp::Ordering::Equal => return count + half,
            std::cmp::Ordering::Greater => removals = first,
            std::cmp::Ordering::Less => {
                excess -= saved;
                count += half;
                removals = rest;
            }
        }
    }
    count + removals.len()
}

#[cfg(test)]
mod tests;
