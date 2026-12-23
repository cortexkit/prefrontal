//! Exact compact-JSON lengths for cap selection, before the one final canonical encoding.
use super::*;

#[derive(Default)]
pub(super) struct ByteCounter(pub usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// The wire structs have no skipped fields or escaped field names. Count punctuation separately
// from values so changing a counter's decimal width never requires serializing its container.
fn object_size(fields: &[(&str, usize)]) -> usize {
    2 + fields.len().saturating_sub(1)
        + fields
            .iter()
            .map(|(key, size)| key.len() + 3 + size)
            .sum::<usize>()
}

fn digits(value: u64) -> usize {
    if value == 0 {
        1
    } else {
        value.ilog10() as usize + 1
    }
}

pub(super) fn array_size(item_bytes: usize, count: usize) -> usize {
    2 + item_bytes + count.saturating_sub(1)
}

pub(super) struct ArraySize {
    items: Vec<usize>,
    first: usize,
    bytes: usize,
}

impl ArraySize {
    pub(super) fn new<T: Serialize>(items: &[T]) -> Result<Self, String> {
        let items = items
            .iter()
            .map(serialized_len)
            .collect::<Result<Vec<_>, _>>()?;
        let bytes = items.iter().sum();
        Ok(Self {
            items,
            first: 0,
            bytes,
        })
    }

    pub(super) fn len(&self) -> usize {
        array_size(self.bytes, self.items.len() - self.first)
    }

    pub(super) fn drop_first(&mut self) -> bool {
        let Some(size) = self.items.get(self.first) else {
            return false;
        };
        self.bytes -= size;
        self.first += 1;
        true
    }

    pub(super) fn retain<T>(self, values: &mut Vec<T>) {
        values.drain(..self.first);
    }
}

fn summary_size(summary: &StanceSummaryV1) -> usize {
    object_size(&[
        ("support", digits(summary.support as u64)),
        ("refine", digits(summary.refine as u64)),
        ("reject", digits(summary.reject as u64)),
        ("uncertain", digits(summary.uncertain as u64)),
    ])
}

pub(super) fn truncation_size(truncation: &TruncationRecordV1) -> usize {
    object_size(&[
        (
            "verdicts_dropped",
            digits(truncation.verdicts_dropped as u64),
        ),
        ("claims_dropped", digits(truncation.claims_dropped as u64)),
        (
            "residual_gaps_dropped",
            digits(truncation.residual_gaps_dropped as u64),
        ),
        (
            "matrix_entries_dropped",
            digits(truncation.matrix_entries_dropped as u64),
        ),
        ("text_bytes_dropped", digits(truncation.text_bytes_dropped)),
    ])
}

pub(super) struct SizedVerdict {
    projection: VerdictProjectionV1,
    fixed_bytes: usize,
    claims: ArraySize,
    gaps: ArraySize,
    narrative_bytes: usize,
    narrative_chunks: std::collections::VecDeque<(usize, usize)>,
}

impl SizedVerdict {
    pub(super) fn new(projection: VerdictProjectionV1) -> Result<Self, String> {
        let fixed_bytes = object_size(&[
            ("member_id", serialized_len(&projection.member_id)?),
            ("round", digits(projection.round as u64)),
            (
                "verdict_status",
                serialized_len(&projection.verdict_status)?,
            ),
            ("stance_summary", 0),
            ("claims", 0),
            ("residual_gaps", 0),
            ("narrative", 0),
        ]);
        let claims = ArraySize::new(&projection.claims)?;
        let gaps = ArraySize::new(&projection.residual_gaps)?;
        // The old algorithm removes up to 512 UTF-8 bytes per step. Measure disjoint suffix
        // chunks once, excluding their quotes, so every possible retained prefix is exact.
        let mut end = projection.narrative.len();
        let mut narrative_chunks = std::collections::VecDeque::new();
        let mut narrative_bytes = 2;
        while end > 0 {
            let mut start = end.saturating_sub(512);
            while !projection.narrative.is_char_boundary(start) {
                start -= 1;
            }
            let bytes = serialized_len(&&projection.narrative[start..end])? - 2;
            narrative_chunks.push_back((start, bytes));
            narrative_bytes += bytes;
            end = start;
        }
        Ok(Self {
            projection,
            fixed_bytes,
            claims,
            gaps,
            narrative_bytes,
            narrative_chunks,
        })
    }

    pub(super) fn len(&self) -> usize {
        self.fixed_bytes
            + self.claims.len()
            + self.gaps.len()
            + self.narrative_bytes
            + summary_size(&self.projection.stance_summary)
    }

    pub(super) fn has_claims(&self) -> bool {
        self.claims.first < self.projection.claims.len()
    }

    pub(super) fn drop_claim(&mut self) {
        let stance = &self.projection.claims[self.claims.first].stance;
        let summary = &mut self.projection.stance_summary;
        match stance {
            ClaimStance::Support => summary.support -= 1,
            ClaimStance::Refine => summary.refine -= 1,
            ClaimStance::Reject => summary.reject -= 1,
            ClaimStance::Uncertain => summary.uncertain -= 1,
        }
        self.claims.drop_first();
    }

    pub(super) fn drop_gap(&mut self) -> bool {
        self.gaps.drop_first()
    }

    pub(super) fn trim_narrative(&mut self) -> Option<usize> {
        let (end, bytes) = self.narrative_chunks.pop_front()?;
        let dropped = self.projection.narrative.len() - end;
        self.projection.narrative.truncate(end);
        self.narrative_bytes -= bytes;
        Some(dropped)
    }

    pub(super) fn finish(mut self) -> VerdictProjectionV1 {
        self.claims.retain(&mut self.projection.claims);
        self.gaps.retain(&mut self.projection.residual_gaps);
        self.projection
    }
}

pub(super) struct MatrixSize {
    sections: [ArraySize; 5],
    fixed_bytes: usize,
}

impl MatrixSize {
    pub(super) fn new(matrix: &MatrixProjectionV1) -> Result<Self, String> {
        Ok(Self {
            sections: [
                ArraySize::new(&matrix.stance_edges)?,
                ArraySize::new(&matrix.claim_overlap)?,
                ArraySize::new(&matrix.citation_health)?,
                ArraySize::new(&matrix.unresolved_targets)?,
                ArraySize::new(&matrix.synthesis_sentinels)?,
            ],
            fixed_bytes: object_size(&[
                ("stance_edges", 0),
                ("claim_overlap", 0),
                ("citation_health", 0),
                ("unresolved_targets", 0),
                ("synthesis_sentinels", 0),
                (
                    "disagreement_ratio",
                    serialized_len(&matrix.disagreement_ratio)?,
                ),
            ]),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.fixed_bytes + self.sections.iter().map(ArraySize::len).sum::<usize>()
    }

    pub(super) fn drop_first(&mut self) -> bool {
        self.sections.iter_mut().any(ArraySize::drop_first)
    }

    pub(super) fn retain(self, matrix: &mut MatrixProjectionV1) {
        let [edges, overlap, health, targets, sentinels] = self.sections;
        edges.retain(&mut matrix.stance_edges);
        overlap.retain(&mut matrix.claim_overlap);
        health.retain(&mut matrix.citation_health);
        targets.retain(&mut matrix.unresolved_targets);
        sentinels.retain(&mut matrix.synthesis_sentinels);
    }
}

pub(super) fn assessment_size(
    partition_id: u32,
    generation: u32,
    fence_digest: &String,
    sentinels: &Vec<AssessmentSentinelV1>,
) -> Result<usize, String> {
    Ok(object_size(&[
        ("schema_version", 1),
        ("partition_id", digits(partition_id as u64)),
        ("generation", digits(generation as u64)),
        ("fence_digest", serialized_len(fence_digest)?),
        ("verdicts", 0),
        ("matrix", 0),
        ("sentinels", serialized_len(sentinels)?),
        ("residual_gaps", 0),
        ("truncation", 0),
    ]))
}
