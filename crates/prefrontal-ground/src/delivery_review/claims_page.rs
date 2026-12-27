use serde_json::{json, Value};

use super::{tool_review_fits, ReviewPage, DELIVERY_REVIEW_BYTE_BUDGET};

#[derive(Clone, Copy)]
pub struct ClaimsSource<'a> {
    pub(super) id: &'a str,
    pub(super) range: Option<&'a str>,
}

impl ClaimsSource<'_> {
    fn call(self, offset: usize) -> Value {
        let mut next =
            json!({"action": "show", "id": self.id, "delivery": "full", "offset": offset});
        if let Some(range) = self.range {
            next["range"] = json!(range);
        }
        next
    }

    pub(super) fn continuation(self, omitted: usize, offset: usize) -> String {
        debug_assert!(offset > 0);
        format!(
            "Worker claims shortened: {omitted} bytes left out; read the rest with offset {offset}: {}",
            self.call(offset),
        )
    }

    pub(super) fn omitted(self, paths_selected: bool) -> String {
        let notice = if paths_selected {
            "A read with `paths` leaves out the worker's claims."
        } else {
            "The worker's claims didn't fit in this reply."
        };
        // Without this a reader takes offset 0 for the page it has just read.
        format!(
            "{notice} With `offset`, the same call shows only the claims, from their beginning, and not the diff: {}",
            self.call(0)
        )
    }
}

/// A full read with an offset and no path selector pages the worker's claims, also when it
/// asks for `transcript` messages: the review has no other pages that an offset could mean.
/// The public tool uses `paths`; the Git review request calls that field `files`.
pub fn is_claims_page_request(input: &Value, path_field: &str) -> bool {
    input["delivery"] == "full"
        && input.get("offset").is_some()
        && input.get(path_field).is_none()
        && ["transcript_filter", "transcript_message"]
            .iter()
            .all(|field| input.get(field).is_none())
}

/// Page the same rendered claims text shown after the Git diff, not the raw
/// declaration. The page budget accounts for JSON escaping as well as UTF-8.
pub(super) fn excerpt(
    claims: &str,
    source: ClaimsSource<'_>,
    offset: usize,
    budget: usize,
    lines: usize,
) -> Result<ReviewPage, String> {
    let render = |page: &Value| {
        let mut text = page["text"].as_str().unwrap_or_default().to_owned();
        if let Some(end) = page["next_offset"].as_u64() {
            let end = end as usize;
            text.push('\n');
            text.push_str(&source.continuation(claims.len() - end, end));
        }
        text
    };
    let page = crate::tool_result_pages::page_fitting(
        claims,
        offset,
        &[],
        Value::Null,
        |next| source.call(next),
        |page| {
            let text = render(page);
            crate::tool_result_pages::fits_text(&text, budget, lines)
                && super::encoded_text_bytes(&text) <= budget
        },
    )?;
    Ok(ReviewPage {
        text: render(&page),
        next_offset: page["next_offset"].as_u64().map(|end| end as usize),
    })
}

pub(super) fn render(claims: &str, source: ClaimsSource<'_>, offset: usize) -> ReviewPage {
    // Work show renders the page in text and as deliveryReview, alongside
    // metadata. Leave room for both copies and the continuation.
    let budget = super::tool_review_budget(false);
    excerpt(
        claims,
        source,
        offset,
        budget,
        crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES,
    )
    .unwrap_or_else(|error| format!("Worker claims page unavailable: {error}").into())
}

pub(super) fn after_diff(
    claims: &str,
    source: ClaimsSource<'_>,
    diff: &str,
    tool_reply: bool,
) -> String {
    let remaining = DELIVERY_REVIEW_BYTE_BUDGET.saturating_sub(diff.len());
    if claims.len() <= remaining && (!tool_reply || tool_review_fits(&[diff, claims], 0, false)) {
        return claims.to_owned();
    }
    let budget = if tool_reply {
        remaining
            .min(super::tool_review_budget(false).saturating_sub(super::encoded_text_bytes(diff)))
    } else {
        remaining
    };
    let lines = crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES
        .saturating_sub(crate::tool_result_pages::text_lines(diff) + 16);
    excerpt(claims, source, 0, budget, lines)
        .map_or_else(|_| source.omitted(false), |page| page.text)
}
