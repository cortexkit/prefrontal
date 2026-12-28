use std::fmt::Write;

use super::hunk_groups::group_tier;
use super::{
    claims_page, classify_hunk, encoded_text_bytes, full_hunks, hunk_stats, render_over_ceiling,
    split_unified_hunks, tool_review_budget, DiffFile, GitReview, ReviewOverflow, ReviewPage,
};

pub(super) fn tool_review_fits(
    sections: &[&str],
    header_reserve: usize,
    files_named: bool,
) -> bool {
    sections
        .iter()
        .map(|text| crate::tool_result_pages::text_lines(text))
        .sum::<usize>()
        <= crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES - 16
        && sections
            .iter()
            .map(|text| encoded_text_bytes(text))
            .sum::<usize>()
            + header_reserve
            <= tool_review_budget(files_named)
}

const HEADINGS: [&str; 3] = [
    "[1 VERIFICATION CODE]",
    "[2 TRUST BOUNDARY]",
    "[3 CHANGED LOGIC]",
];

#[derive(Clone, Copy, Default)]
struct Size {
    raw: usize,
    escaped: usize,
    newlines: usize,
}

impl Size {
    fn of(text: &str) -> Self {
        Self {
            raw: text.len(),
            // Inside an open JSON string, there are no enclosing quotes per fragment.
            escaped: encoded_text_bytes(text) - 2,
            newlines: text.bytes().filter(|&b| b == b'\n').count(),
        }
    }

    fn plus(self, other: Self) -> Self {
        Self {
            raw: self.raw + other.raw,
            escaped: self.escaped + other.escaped,
            newlines: self.newlines + other.newlines,
        }
    }

    fn minus(self, other: Self) -> Self {
        Self {
            raw: self.raw - other.raw,
            escaped: self.escaped - other.escaped,
            newlines: self.newlines - other.newlines,
        }
    }
}

struct ReviewFile {
    ordinal: usize,
    rows: [String; 3],
    size: Size,
    omitted: String,
}

impl ReviewFile {
    fn new(ordinal: usize, file: &DiffFile, rows: [String; 3]) -> Self {
        let size = rows
            .iter()
            .fold(Size::default(), |size, row| size.plus(Size::of(row)));
        let omitted = format!(
            "  {}  {} bytes of diff\n",
            file.display_path(),
            file.hunks.len()
        );
        Self {
            ordinal,
            rows,
            size,
            omitted,
        }
    }
}

fn review_files(files: &[DiffFile]) -> Vec<ReviewFile> {
    let mut classified: Vec<_> = files
        .iter()
        .enumerate()
        .map(|(ordinal, file)| {
            let mut tiers: [Vec<&str>; 3] = Default::default();
            for hunk in split_unified_hunks(&file.hunks) {
                tiers[classify_hunk(file, hunk) as usize].push(hunk);
            }
            (ordinal, file, tiers)
        })
        .collect();
    classified.sort_by_key(|(_, file, tiers)| {
        tiers
            .iter()
            .position(|hunks| !hunks.is_empty())
            .unwrap_or_else(|| file.tier() as usize)
    });
    let mut grouped: [_; 3] = std::array::from_fn(|tier| {
        group_tier(
            classified
                .iter()
                .map(|(_, file, tiers)| (*file, tiers[tier].as_slice())),
        )
        .into_iter()
    });
    classified
        .iter()
        .map(|(ordinal, file, tiers)| {
            let hunk_count = tiers.iter().map(Vec::len).sum::<usize>();
            let rows = std::array::from_fn(|tier| {
                let group = grouped[tier].next().unwrap();
                let mut row = group.shared;
                if !group.unique.is_empty() || (hunk_count == 0 && file.tier() as usize == tier) {
                    let text = group.unique.join("\n");
                    let (added, removed) = if group.unique.len() == hunk_count {
                        (file.insertions, file.deletions)
                    } else {
                        hunk_stats(&text)
                    };
                    let _ = writeln!(
                        row,
                        "  {}  +{added}/-{removed}\n{}",
                        file.display_path(),
                        full_hunks(&text)
                    );
                }
                row
            });
            ReviewFile::new(*ordinal, file, rows)
        })
        .collect()
}

/// A Git snapshot rendered to whole-file units before the tool envelope is known.
/// A file with test and production hunks still contributes one admission unit.
pub struct FullReviewPlan {
    header: String,
    files: Vec<ReviewFile>,
    claims: String,
    claims_id: String,
    claims_range: Option<String>,
    named: bool,
    raw_budget: usize,
    refusal: String,
    inventory_call: String,
    /// Names the call that reads the files listed under it. It stands there once: a call
    /// for each file took more room than the diffs that it left out.
    omitted_heading: String,
    pub before: String,
    pub after: String,
    /// `after` without the text of the worker's internal docs. A long report
    /// must not take the room of the code, so its text is shown only in a
    /// package that has room for everything.
    pub after_without_reports: Option<String>,
    pub report_navigation: String,
    pub report_bodies: Vec<String>,
}

impl FullReviewPlan {
    pub(super) fn new(
        item_id: &str,
        review: &GitReview,
        header: String,
        claims: String,
        source: claims_page::ClaimsSource<'_>,
        named: bool,
        raw_budget: usize,
    ) -> Self {
        let range = format!("{}..{}", review.base, review.candidate);
        let files = review_files(&review.files);
        let refusal = if files.is_empty() {
            String::new()
        } else {
            render_over_ceiling(
                item_id,
                review,
                &source.omitted(named),
                ReviewOverflow::WholeFile,
            )
        };
        Self {
            header,
            files,
            claims,
            claims_id: source.id.into(),
            claims_range: source.range.map(str::to_owned),
            named,
            raw_budget,
            refusal,
            inventory_call: serde_json::json!({"action":"show", "id":source.id, "delivery":"files", "range":range}).to_string(),
            omitted_heading: format!(
                "\nNot shown here. Read one or more of these files with this call, with their paths in `paths`:\n{}\n",
                serde_json::json!({"action":"show", "id":source.id, "delivery":"full", "range":range, "paths":["<path>"]}),
            ),
            before: String::new(),
            after: String::new(),
            after_without_reports: None,
            report_navigation: String::new(),
            report_bodies: Vec::new(),
        }
    }

    pub fn has_no_diff(&self) -> bool {
        self.files.is_empty()
    }

    fn source(&self) -> claims_page::ClaimsSource<'_> {
        claims_page::ClaimsSource {
            id: &self.claims_id,
            range: self.claims_range.as_deref(),
        }
    }

    fn headings(shown: usize, total: usize) -> [String; 3] {
        std::array::from_fn(|tier| {
            let complete = if shown == total && tier < 2 {
                "  (always complete)"
            } else {
                ""
            };
            let separator = if tier == 0 { "" } else { "\n" };
            format!("{separator}{}{complete}\n", HEADINGS[tier])
        })
    }

    fn size_label(shown: usize, total: usize) -> String {
        if shown == total {
            " KiB rendered · rendered in full\n\n".to_owned()
        } else {
            format!(" KiB rendered · partial: {shown} of {total} files shown\n\n")
        }
    }

    // Measure alternate prefixes without copying or serializing their diff bodies again.
    pub fn render(&self, escaped_budget: usize, newline_budget: usize) -> Option<String> {
        self.render_page(escaped_budget, newline_budget)
            .map(|page| page.text)
    }

    pub fn render_page(&self, escaped_budget: usize, newline_budget: usize) -> Option<ReviewPage> {
        if self.has_no_diff() {
            return self
                .render_no_diff(escaped_budget, newline_budget, true)
                .map(Into::into);
        }
        let Some(short) = &self.after_without_reports else {
            return self.render_files(&self.after, false, escaped_budget, newline_budget);
        };
        self.render_files(&self.after, true, escaped_budget, newline_budget)
            .or_else(|| self.render_files(short, false, escaped_budget, newline_budget))
    }

    fn render_files(
        &self,
        after: &str,
        only_complete: bool,
        escaped_budget: usize,
        newline_budget: usize,
    ) -> Option<ReviewPage> {
        let total = self.files.len();
        let source = self.source();
        let pointer = source.omitted(self.named);
        let full_claims = if self.named { &pointer } else { &self.claims };
        let full_claims_size = Size::of(full_claims);
        let fixed = Size::of(&self.before)
            .plus(Size::of(&self.header))
            .plus(Size::of("\n"))
            .plus(Size::of(after));
        let row_total = self
            .files
            .iter()
            .fold(Size::default(), |size, file| size.plus(file.size));
        let mut files: Vec<_> = self.files.iter().collect();
        let full_headings = Self::headings(total, total);
        let full_size = fixed
            .plus(row_total)
            .plus(Size::of(&full_headings.concat()));
        let with_header = |size: Size, shown| {
            let label = Self::size_label(shown, total);
            let without_digits = size.plus(Size::of(&label));
            let kib = kib_rendered(without_digits.raw);
            without_digits.plus(Size::of(&kib.to_string()))
        };
        let fits = |size: Size| {
            size.raw <= self.raw_budget
                && size.escaped <= escaped_budget
                && size.newlines <= newline_budget
        };
        if fits(with_header(full_size.plus(full_claims_size), total)) {
            return Some(self.assemble(&files, total, "", full_claims, after).into());
        }
        if only_complete {
            return None;
        }
        // A file that can't fit alone would leave no room for the others, which are shown up to
        // the first one without room. Name it after them: it has pages of its own.
        let headings = Size::of(&Self::headings(0, total).concat());
        files.sort_by_key(|file| !fits(with_header(fixed.plus(headings).plus(file.size), 1)));

        let pointer_size = Size::of(&pointer);
        let fits_with_claims = |size: Size, shown| {
            fits(with_header(size.plus(pointer_size), shown))
                || fits(with_header(size.plus(full_claims_size), shown))
        };
        let (shown, size, navigation) = if fits_with_claims(full_size, total) {
            (total, full_size, String::new())
        } else {
            let partial_size = fixed
                .plus(row_total)
                .plus(Size::of(&Self::headings(0, total).concat()));
            let mut size = partial_size.plus(Size::of(&self.omitted_heading));
            let mut found = None;
            for (index, file) in files.iter().enumerate().skip(1).rev() {
                size = size.minus(file.size).plus(Size::of(&file.omitted));
                if fits_with_claims(size, index) {
                    found = Some((index, size, self.omitted_calls(&files[index..])));
                    break;
                }
            }
            // With very many files the list alone can prevent even one whole file
            // from fitting. Then reserve space for the inventory's call instead and
            // list only the files that fit.
            found.or_else(|| {
                self.render_with_compact_navigation(&files, partial_size, fits_with_claims)
            })?
        };

        let claims = if self.named {
            pointer.into()
        } else if fits(with_header(size.plus(full_claims_size), shown)) {
            full_claims.to_owned().into()
        } else {
            let used = with_header(size, shown);
            let remaining = self
                .raw_budget
                .saturating_sub(used.raw)
                .min(escaped_budget.saturating_sub(used.escaped));
            let lines = newline_budget.saturating_sub(used.newlines) + 1;
            claims_page::excerpt(full_claims, source, 0, remaining, lines)
                .ok()
                .filter(|page| fits(with_header(size.plus(Size::of(&page.text)), shown)))
                .unwrap_or(ReviewPage {
                    text: pointer,
                    next_offset: Some(0),
                })
        };
        Some(ReviewPage {
            text: self.assemble(&files, shown, &navigation, &claims.text, after),
            next_offset: claims.next_offset,
        })
    }

    fn render_with_compact_navigation(
        &self,
        files: &[&ReviewFile],
        mut size: Size,
        fits: impl Fn(Size, usize) -> bool,
    ) -> Option<(usize, Size, String)> {
        let total = files.len();
        for (shown, file) in files.iter().enumerate().skip(1).rev() {
            size = size.minus(file.size);
            let mut summary = self.omitted_summary(total - shown);
            if !fits(size.plus(Size::of(&summary)), shown) {
                continue;
            }
            let mut end = shown;
            let mut calls_size = size.plus(Size::of(&self.omitted_heading));
            for file in &files[shown..total - 1] {
                let with_call = calls_size.plus(Size::of(&file.omitted));
                let next_summary = self.omitted_summary(total - end - 1);
                if !fits(with_call.plus(Size::of(&next_summary)), shown) {
                    break;
                }
                end += 1;
                calls_size = with_call;
                summary = next_summary;
            }
            let mut navigation = self.omitted_calls(&files[shown..end]);
            navigation.push_str(&summary);
            return Some((shown, size.plus(Size::of(&navigation)), navigation));
        }
        None
    }

    fn omitted_calls(&self, files: &[&ReviewFile]) -> String {
        let mut calls = String::new();
        if !files.is_empty() {
            calls.push_str(&self.omitted_heading);
            for file in files {
                calls.push_str(&file.omitted);
            }
        }
        calls
    }

    fn omitted_summary(&self, remaining: usize) -> String {
        format!(
            "\nFiles not shown: {remaining}. This call lists every file in the delivery:\n{}\n",
            self.inventory_call
        )
    }

    fn assemble(
        &self,
        files: &[&ReviewFile],
        shown: usize,
        navigation: &str,
        claims: &str,
        after: &str,
    ) -> String {
        let mut selected = files[..shown].to_vec();
        selected.sort_by_key(|file| file.ordinal);
        let mut body = String::new();
        for (tier, heading) in Self::headings(shown, self.files.len()).iter().enumerate() {
            body.push_str(heading);
            for file in &selected {
                body.push_str(&file.rows[tier]);
            }
        }
        body.push_str(navigation);
        let label = Self::size_label(shown, self.files.len());
        let kib = kib_rendered(
            self.before.len()
                + self.header.len()
                + label.len()
                + body.len()
                + 1
                + claims.len()
                + after.len(),
        );
        let mut output = self.before.clone();
        let _ = write!(output, "{}{kib}{label}{body}\n{claims}{after}", self.header);
        output
    }

    fn render_no_diff(
        &self,
        escaped_budget: usize,
        newline_budget: usize,
        inline_reports: bool,
    ) -> Option<String> {
        let fits = |size: Size| {
            size.raw <= self.raw_budget
                && size.escaped <= escaped_budget
                && size.newlines <= newline_budget
        };
        let mut size = [
            &self.before,
            &self.header,
            &self.after,
            &self.report_navigation,
        ]
        .into_iter()
        .fold(Size::default(), |size, text| size.plus(Size::of(text)));
        let pointer = self.source().omitted(self.named);
        let claims = if !self.named && fits(size.plus(Size::of(&self.claims))) {
            &self.claims
        } else {
            &pointer
        };
        size = size.plus(Size::of(claims));
        if !fits(size) {
            return None;
        }
        let mut out = format!(
            "{}{}{claims}{}{}",
            self.before, self.header, self.after, self.report_navigation
        );
        if inline_reports {
            for body in &self.report_bodies {
                let with_body = size.plus(Size::of(body));
                if fits(with_body) {
                    out.push_str(body);
                    size = with_body;
                }
            }
        }
        Some(out)
    }

    pub fn fallback(&self) -> String {
        if !self.has_no_diff() {
            return self.refusal.clone();
        }
        // If the package cannot fit beside the work item and execution details,
        // return just the review inventory and the calls to read its documents.
        self.render_no_diff(
            crate::tool_result_pages::PAGE_BYTES - 512,
            crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES - 4,
            false,
        )
        .unwrap_or_else(|| {
            format!(
                "The delivery is its internal docs. List them with:\n{}\n{}",
                serde_json::json!({"action":"show", "id":self.claims_id, "delivery":"files"}),
                self.report_navigation,
            )
        })
    }
}

fn kib_rendered(bytes_without_digits: usize) -> usize {
    let kib = bytes_without_digits / 1024;
    let rounded = (bytes_without_digits + kib.to_string().len()) / 1024;
    (bytes_without_digits + rounded.to_string().len()) / 1024
}
