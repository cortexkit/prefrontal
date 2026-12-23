use std::collections::HashSet;

#[derive(Clone)]
struct Characters {
    ranges: Vec<(u32, u32)>,
    negated: bool,
}

impl Characters {
    fn any() -> Self {
        Self {
            ranges: Vec::new(),
            negated: true,
        }
    }

    fn contains(&self, c: u32) -> bool {
        self.ranges
            .iter()
            .any(|&(start, end)| start <= c && c <= end)
            != self.negated
    }

    fn overlaps(&self, other: &Self) -> bool {
        // Membership changes only at range boundaries. Include the starts of
        // valid Unicode ranges and the character after '/' for complemented sets.
        let mut candidates = vec![1, b'/' as u32 + 1, 0xe000];
        for &(start, end) in self.ranges.iter().chain(&other.ranges) {
            candidates.extend([start, end + 1]);
        }
        candidates.into_iter().any(|c| {
            c != b'/' as u32
                && c != 0
                && char::from_u32(c).is_some()
                && self.contains(c)
                && other.contains(c)
        })
    }
}

struct Atom {
    characters: Characters,
    repeat: bool,
}

fn segment_atoms(segment: &str) -> Option<Vec<Atom>> {
    let chars = segment.chars().collect::<Vec<_>>();
    let mut atoms = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        let characters = match c {
            '*' | '?' => Characters::any(),
            '[' => {
                let negated = chars.get(i) == Some(&'!');
                i += usize::from(negated);
                let start = i;
                // A closing bracket in the first position is a literal member.
                if chars.get(i) == Some(&']') {
                    i += 1;
                }
                while chars.get(i).is_some_and(|c| *c != ']') {
                    i += 1;
                }
                if i == chars.len() {
                    return None;
                }
                let end = i;
                i += 1;
                let mut ranges = Vec::new();
                let mut j = start;
                while j < end {
                    if j + 2 < end && chars[j + 1] == '-' {
                        ranges.push((chars[j] as u32, chars[j + 2] as u32));
                        j += 3;
                    } else {
                        ranges.push((chars[j] as u32, chars[j] as u32));
                        j += 1;
                    }
                }
                Characters { ranges, negated }
            }
            _ => Characters {
                ranges: vec![(c as u32, c as u32)],
                negated: false,
            },
        };
        atoms.push(Atom {
            characters,
            repeat: c == '*',
        });
    }
    Some(atoms)
}

fn segments_intersect(left: &[Atom], right: &[Atom]) -> bool {
    let mut pending = vec![(0, 0, false)];
    let mut visited = HashSet::new();
    while let Some((l, r, consumed)) = pending.pop() {
        if !visited.insert((l, r, consumed)) {
            continue;
        }
        if l == left.len() && r == right.len() && consumed {
            return true;
        }
        if left.get(l).is_some_and(|atom| atom.repeat) {
            pending.push((l + 1, r, consumed));
        }
        if right.get(r).is_some_and(|atom| atom.repeat) {
            pending.push((l, r + 1, consumed));
        }
        if let (Some(a), Some(b)) = (left.get(l), right.get(r)) {
            if a.characters.overlaps(&b.characters) {
                pending.push((l + usize::from(!a.repeat), r + usize::from(!b.repeat), true));
            }
        }
    }
    false
}

/// A conflict in one of these is resolved at merge by regenerating it, so sharing one never orders two slices.
pub const LOCKFILE_NAMES: &[&str] = &[
    "Cargo.lock",
    "bun.lock",
    "bun.lockb",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
];

/// Whether a fence entry names a lockfile: its last path segment, at any
/// directory depth, is exactly one of `LOCKFILE_NAMES`. A trailing slash names
/// a directory, never a lockfile.
pub fn is_lockfile(fence: &str) -> bool {
    let fence = fence.trim();
    !fence.ends_with('/')
        && fence
            .rsplit('/')
            .next()
            .is_some_and(|name| LOCKFILE_NAMES.contains(&name))
}

/// Decide whether some path satisfies both fences, not whether either fence's
/// spelling matches the other. `**` consumes zero or more whole path segments.
pub fn intersects(left: &str, right: &str) -> bool {
    // Mint validates globs. If a legacy row contains unsupported syntax, retain
    // launch ordering rather than treating an unrecognized fence as disjoint.
    if glob::Pattern::new(left).is_err() || glob::Pattern::new(right).is_err() {
        return true;
    }
    let parse = |pattern: &str| {
        let mut segments = pattern
            .trim_end_matches('/')
            .split('/')
            .map(|segment| {
                if segment == "**" {
                    Some(None)
                } else {
                    segment_atoms(segment).map(Some)
                }
            })
            .collect::<Option<Vec<_>>>()?;
        // Legacy rows may still use a trailing slash to name a subtree.
        if pattern.ends_with('/') {
            segments.push(None);
        }
        Some(segments)
    };
    let (Some(left), Some(right)) = (parse(left), parse(right)) else {
        return true;
    };
    let mut pending = vec![(0, 0)];
    let mut visited = HashSet::new();
    while let Some((l, r)) = pending.pop() {
        if !visited.insert((l, r)) {
            continue;
        }
        if l == left.len() && r == right.len() {
            return true;
        }
        if left.get(l).is_some_and(Option::is_none) {
            pending.push((l + 1, r));
        }
        if right.get(r).is_some_and(Option::is_none) {
            pending.push((l, r + 1));
        }
        if let (Some(a), Some(b)) = (left.get(l), right.get(r)) {
            if match (a, b) {
                (Some(a), Some(b)) => segments_intersect(a, b),
                _ => true,
            } {
                pending.push((l + usize::from(a.is_some()), r + usize::from(b.is_some())));
            }
        }
    }
    false
}
