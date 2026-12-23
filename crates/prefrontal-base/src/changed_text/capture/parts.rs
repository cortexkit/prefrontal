use super::{Capture, CaptureLimits, CapturedFile, Refusal, ReviewOverflow};

#[derive(Clone, Copy)]
pub(crate) struct ReviewPartLimits {
    pub files: usize,
    pub parts: usize,
}

#[derive(Debug)]
pub(crate) struct ReviewCapture {
    pub capture: Capture,
    /// File indices into the capture; files with no review work need no slot.
    pub parts: Vec<Vec<usize>>,
    pub byte_overflow: Option<Refusal>,
}

pub(super) struct Collector {
    cap: u64,
    limits: ReviewPartLimits,
    compacting: bool,
    retaining: bool,
    costs: Vec<Cost>,
    bounded_bytes: u64,
    eligible: usize,
}

impl Collector {
    pub(super) fn new(limits: CaptureLimits, parts: ReviewPartLimits) -> Self {
        Self {
            cap: limits.total_bytes,
            limits: parts,
            compacting: false,
            retaining: true,
            costs: Vec::new(),
            bounded_bytes: 0,
            eligible: 0,
        }
    }

    pub(super) fn push(&mut self, capture: &mut Capture, mut file: CapturedFile) {
        if !self.compacting
            && (capture.kept_bytes.saturating_add(file.retained_bytes()) > self.cap
                || self.eligible + usize::from(file.review_eligible())
                    > self.limits.files.saturating_mul(self.limits.parts))
        {
            self.compacting = true;
            self.costs.clear();
            self.bounded_bytes = 0;
            self.eligible = 0;
            capture.kept_bytes = 0;
            for earlier in &mut capture.files {
                self.account(earlier, &mut capture.kept_bytes);
            }
        }
        self.account(&mut file, &mut capture.kept_bytes);
        if self.retaining
            && (self.bounded_bytes > self.cap.saturating_mul(self.limits.parts as u64)
                || self.eligible > self.limits.files.saturating_mul(self.limits.parts))
        {
            // The review already needs more parts than the call permits. Keep
            // the inventory for the exact count and largest-files list, not the text.
            self.retaining = false;
            self.compacting = true;
            for earlier in &mut capture.files {
                earlier.drop_text();
            }
            file.drop_text();
            capture.kept_bytes = 0;
        }
        capture.files.push(file);
    }

    fn account(&mut self, file: &mut CapturedFile, kept: &mut u64) {
        let eligible = file.review_eligible();
        if self.compacting {
            if eligible {
                file.compact();
            } else {
                file.drop_text();
            }
        }
        let bytes = if eligible { file.retained_bytes() } else { 0 };
        self.eligible += usize::from(eligible);
        self.bounded_bytes = self.bounded_bytes.saturating_add(bytes.min(self.cap));
        self.costs.push(Cost { bytes, eligible });
        if !self.retaining {
            file.drop_text();
        }
        *kept = kept.saturating_add(file.retained_bytes());
    }

    pub(super) fn finish(self, mut capture: Capture) -> ReviewCapture {
        let mut overflow = ReviewOverflow::default();
        let mut indices = Vec::new();
        for (index, cost) in self.costs.iter().enumerate() {
            if cost.eligible {
                indices.push((index, capture.files[index].path.as_str(), cost));
                overflow.record(&capture.files[index].path, cost.bytes);
            }
        }
        let byte_overflow = (overflow.bytes > self.cap).then(|| overflow.refuse(self.cap));
        let parts = if byte_overflow.is_none() && self.eligible <= self.limits.files {
            vec![indices.iter().map(|(index, _, _)| *index).collect()]
        } else {
            let mut packing = Packing {
                cap: self.cap,
                file_limit: self.limits.files,
                parts: Vec::new(),
                bytes: 0,
            };
            packing.directories(&indices, 0);
            packing.parts
        };
        if parts.len() > self.limits.parts && self.retaining {
            // Directory boundaries can require more parts than the raw totals.
            for file in &mut capture.files {
                file.drop_text();
            }
            capture.kept_bytes = 0;
        }
        ReviewCapture {
            capture,
            parts,
            byte_overflow,
        }
    }
}

struct Cost {
    bytes: u64,
    eligible: bool,
}

type Entry<'a> = (usize, &'a str, &'a Cost);

struct Packing {
    cap: u64,
    file_limit: usize,
    parts: Vec<Vec<usize>>,
    bytes: u64,
}

impl Packing {
    fn directories(&mut self, mut entries: &[Entry<'_>], prefix: usize) {
        while let Some((_, path, _)) = entries.first() {
            let dir = path[prefix..].split_once('/');
            let end = dir.map_or(1, |(dir, _)| {
                let name = &path[..prefix + dir.len() + 1];
                entries.partition_point(|(_, path, _)| path.starts_with(name))
            });
            let (unit, remaining) = entries.split_at(end);
            let bytes = unit.iter().map(|(_, _, cost)| cost.bytes).sum::<u64>();
            if let Some((dir, _)) = dir.filter(|_| bytes > self.cap || end > self.file_limit) {
                self.directories(unit, prefix + dir.len() + 1);
            } else {
                self.push(unit, bytes);
            }
            entries = remaining;
        }
    }

    fn push(&mut self, entries: &[Entry<'_>], bytes: u64) {
        // A file that still exceeds the part cap after compaction goes alone;
        // capture_file has already applied the per-file retained-hunk limit.
        if self.parts.last().is_none_or(|part| {
            self.bytes > self.cap
                || bytes > self.cap
                || self.bytes.saturating_add(bytes) > self.cap
                || part.len() + entries.len() > self.file_limit
        }) {
            self.parts.push(Vec::new());
            self.bytes = 0;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.parts
            .last_mut()
            .unwrap()
            .extend(entries.iter().map(|entry| entry.0));
    }
}
