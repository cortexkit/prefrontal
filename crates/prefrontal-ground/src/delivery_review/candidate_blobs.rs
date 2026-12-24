//! Read candidate Rust sources in one Git process, using object sizes as framing.

use super::{cfg_test_regions, FileStat, LineRange};
use std::collections::HashMap;

pub(super) fn test_regions(
    repo: &str,
    candidate: &str,
    stats: &[FileStat],
    git: &impl Fn(&str, &[&str], &[u8]) -> Result<Vec<u8>, String>,
) -> Result<HashMap<String, Vec<LineRange>>, String> {
    // Read candidate blobs for every changed Rust file so trust-boundary
    // hunks inside cfg(test) items are counted and tiered like changed-logic
    // hunks. Files already tiered as verification need no regions because
    // every hunk in them already renders in tier 1, but including them keeps
    // the count over every changed file truthful without a second filter.
    let eligible = stats
        .iter()
        // Requests and answers are separated by line ends, because the option for
        // NULs in both is newer than the Git on many computers. A file with a
        // line end in its name is only tiered less precisely.
        .filter(|stat| stat.path.ends_with(".rs") && !stat.path.contains('\n'))
        .collect::<Vec<_>>();
    if eligible.is_empty() {
        return Ok(HashMap::new());
    }
    let mut input = Vec::new();
    for stat in &eligible {
        input.extend_from_slice(format!("{candidate}:{}", stat.path).as_bytes());
        input.push(b'\n');
    }
    let output = git(repo, &["cat-file", "--batch"], &input)?;
    let mut remaining = output.as_slice();
    let mut regions = HashMap::new();
    for stat in eligible {
        let end = remaining
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or("git cat-file batch header is unterminated")?;
        let header = &remaining[..end];
        remaining = &remaining[end + 1..];
        // Deleted files have no candidate blob and therefore no post-image test regions.
        if header.ends_with(b" missing") {
            continue;
        }
        let header = std::str::from_utf8(header).map_err(|_| "invalid git batch header")?;
        let mut fields = header.split(' ');
        let _oid = fields.next().ok_or("git batch object id absent")?;
        let kind = fields.next().ok_or("git batch object type absent")?;
        let size = fields
            .next()
            .and_then(|size| size.parse::<usize>().ok())
            .ok_or("invalid git batch object size")?;
        if fields.next().is_some() || remaining.get(size) != Some(&b'\n') {
            return Err("malformed git batch object framing".to_string());
        }
        if kind == "blob" {
            regions.insert(stat.path.clone(), cfg_test_regions(&remaining[..size]));
        }
        remaining = &remaining[size + 1..];
    }
    if !remaining.is_empty() {
        return Err("unexpected trailing git batch output".to_string());
    }
    Ok(regions)
}
