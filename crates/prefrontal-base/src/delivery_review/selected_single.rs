//! Targeted single-file reads: one path, full diff when it fits, pages when it does not.
//!
//! When `paths` names exactly one file and `delivery` is `"full"`, the review
//! renders that file's diff in full when it fits the reply budget, and pages it
//! by whole hunks, or by rendered-diff lines inside an oversized hunk. Targeted
//! reads never return the `PACKAGE NOT RENDERED` navigation list pointing at the
//! same single file, and never repeat the worker's claims block: a pointer names
//! the full read that holds them.

use serde_json::{json, Value};

use super::{encoded_text_bytes, ReviewPage, DELIVERY_REVIEW_BYTE_BUDGET};

/// Requested line offset into the single file's rendered diff. Defaults to 0.
pub(crate) fn page_offset(params: &Value) -> usize {
    params
        .get("offset")
        .and_then(Value::as_u64)
        .and_then(|offset| usize::try_from(offset).ok())
        .unwrap_or(0)
}

/// Whether this is the single-file paging shape: `delivery="full"` with exactly
/// one requested path and exactly one file surviving selection.
fn is_single_file_request(params: &Value, review: &super::GitReview, files_named: bool) -> bool {
    if !files_named || review.files.len() != 1 {
        return false;
    }
    let delivery_full = params.get("delivery").and_then(Value::as_str) == Some("full");
    if !delivery_full {
        return false;
    }
    let requested_single = params
        .get("files")
        .and_then(Value::as_array)
        .is_some_and(|files| files.len() == 1);
    requested_single
}

/// Whether the render input is the single-file paging shape for the
/// `work.render_show` offset gate: `delivery="full"` with exactly one path and
/// no transcript selectors. The caller already validated the offset integer.
pub(crate) fn is_single_file_render_input(input: &Value) -> bool {
    if input.get("delivery").and_then(Value::as_str) != Some("full") {
        return false;
    }
    let single_path = input
        .get("paths")
        .and_then(Value::as_array)
        .is_some_and(|paths| paths.len() == 1);
    if !single_path {
        return false;
    }
    if input.get("transcript").is_some()
        || input.get("transcript_filter").is_some()
        || input.get("transcript_message").is_some()
    {
        return false;
    }
    true
}

// Even the text-only fallback needs room for its envelope and the note that
// explains why the surrounding metadata was left out.
const PAGE_TEXT_BUDGET: usize = crate::tool_result_pages::PAGE_BYTES - 512;

/// Keep the cursor in rendered lines so existing calls still resume at the same line.
fn render_single_file_page(
    id: &str,
    path: &str,
    header_base: &str,
    full_body: &str,
    claims_pointer: &str,
    params: &Value,
) -> ReviewPage {
    let lines: Vec<_> = full_body.lines().collect();
    let total_lines = lines.len();
    let offset = page_offset(params).min(total_lines);
    if offset >= total_lines {
        return format!(
            "{header_base}0 KiB rendered · past the last of {total_lines} rendered lines\n\n\
             No more lines: the diff of {path} has {total_lines} rendered lines.\n\n{claims_pointer}"
        ).into();
    }

    let range_arg = params
        .get("range")
        .and_then(Value::as_str)
        .map(|range| format!(", range={}", json!(range)))
        .unwrap_or_default();
    let next_call = format!(
        "\nMore lines follow. Next page: work(action=\"show\", id={}, delivery=\"full\"{range_arg}, paths={}, offset=",
        json!(id),
        json!([path]),
    );
    let label = |end| {
        if offset == 0 && end == total_lines {
            " KiB rendered · rendered in full".to_owned()
        } else {
            format!(
                " KiB rendered · lines {}-{end} of {total_lines} rendered lines",
                offset + 1
            )
        }
    };
    // Reserve the widest possible offset and size label before selecting any
    // code. JSON escaping, not the raw string length, limits the tool reply.
    let budget = PAGE_TEXT_BUDGET.min(DELIVERY_REVIEW_BYTE_BUDGET);
    let fixed = |label: &str, continuation: &str| {
        encoded_text_bytes(&format!(
            "{header_base}64{label}\n\n\n\n{claims_pointer}{continuation}"
        ))
    };
    let final_budget = budget.saturating_sub(fixed(&label(total_lines), ""));
    let partial_budget = budget.saturating_sub(fixed(
        &label(total_lines - 1),
        &format!("{next_call}{total_lines})"),
    ));
    let lines_available = |continuation: &str| {
        crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES.saturating_sub(
            crate::tool_result_pages::text_lines(&format!(
                "{header_base}64\n\n\n\n{claims_pointer}{continuation}"
            )),
        )
    };
    let end = page_end(
        &lines,
        offset,
        partial_budget,
        final_budget,
        lines_available(&next_call),
        lines_available(""),
    );
    if end == offset {
        return format!(
            "Rendered diff line {} of {total_lines} in {} does not fit in one reply on its own. Read that line from the checkout or with `git show`.\n\n{claims_pointer}",
            offset + 1,
            json!(path),
        ).into();
    }

    let body = lines[offset..end].join("\n");
    let continuation = if end < total_lines {
        format!("{next_call}{end})")
    } else {
        String::new()
    };
    let label = label(end);
    let bytes_without_size = header_base.len()
        + label.len()
        + body.len()
        + claims_pointer.len()
        + continuation.len()
        + 4;
    let size_digits = (bytes_without_size / 1024).to_string().len();
    let kib = (bytes_without_size + size_digits) / 1024;
    ReviewPage {
        text: format!("{header_base}{kib}{label}\n\n{body}\n\n{claims_pointer}{continuation}"),
        next_offset: (end < total_lines).then_some(end),
    }
}

fn page_end(
    lines: &[&str],
    offset: usize,
    partial_budget: usize,
    final_budget: usize,
    partial_lines: usize,
    final_lines: usize,
) -> usize {
    let mut line_end = offset;
    let mut hunk_end = offset;
    let mut bytes = 0;
    for (index, line) in lines.iter().enumerate().skip(offset) {
        // After the first line the encoded newline costs the same as the two
        // quotes counted by encoded_text_bytes.
        bytes += encoded_text_bytes(line) - if index == offset { 2 } else { 0 };
        let next = index + 1;
        let count = next - offset;
        if next == lines.len() && bytes <= final_budget && count <= final_lines {
            return next;
        }
        if bytes > partial_budget.max(final_budget) || count > partial_lines.max(final_lines) {
            break;
        }
        if next == lines.len() || bytes > partial_budget || count > partial_lines {
            continue;
        }
        line_end = next;
        // Unified hunks are indented four spaces in the rendered body. A
        // heading or file stat is not a hunk and shouldn't get a page alone
        // just because the very first hunk doesn't fit whole.
        if line.starts_with("    ")
            && (!lines[next].starts_with("    ") || lines[next].starts_with("    @@"))
        {
            hunk_end = next;
        }
    }
    if hunk_end > offset {
        hunk_end
    } else {
        line_end
    }
}

/// Full doctrine body for one file without per-file limits, so paging slices
/// the true diff rather than an abbreviated stat line.
fn full_single_file_body(review: &super::GitReview) -> String {
    let unlimited = super::FileLimits {
        named: true,
        per_file_bytes: usize::MAX,
    };
    super::render_doctrine_sections(&review.files, true, unlimited, unlimited)
}

/// Header prefix for the single file, without the size suffix.
///
/// Mirrors the whole-delivery header (delivery id, candidate, base, tree state,
/// uncommitted/stray lines and file counts) so targeted pages keep the same
/// coordinates. Ends in `· ~` for the assembler's size suffix.
fn single_file_header_base(item_id: &str, review: &super::GitReview, claims: &Value) -> String {
    let mut header = format!(
        "DELIVERY {item_id} · candidate {} · base {} ({}) · tree {}",
        super::short_sha(&review.candidate),
        super::short_sha(&review.base),
        review.base_source,
        review.tree_state,
    );
    if let Some(work) = review.uncommitted_work {
        header.push_str(&format!(
            "\nUNCOMMITTED WORK IN WORKTREE: {} files (+{}/-{}) not in candidate {} - prompt the worker to commit before judging the diff",
            work.files,
            work.insertions,
            work.deletions,
            super::short_sha(&review.candidate),
        ));
    }
    // Stray paths are header coordinates, not part of the omitted claims block.
    if let Some(stray) = super::stray_dirty_paths_claim(claims) {
        if encoded_text_bytes(&stray) <= 1024 {
            header.push_str(&format!(
                "\nSTRAY DIRTY PATHS: {stray} - not in declared changed_files; harvest proceeded with this caveat",
            ));
        } else {
            header.push_str("\nSTRAY DIRTY PATHS: too long to list here; read them in the worker's claims with `work show` without `paths`.");
        }
    }
    header.push_str(&format!(
        "\n{} files · +{}/-{} · ~",
        review.files.len(),
        review.insertions,
        review.deletions,
    ));
    header
}

/// Try the single-file path. Returns `Some` when the request is the
/// single-file shape (handled here, never as `PACKAGE NOT RENDERED`), else
/// `None` for the normal selection flow.
pub(super) fn try_render_package(
    item_id: &str,
    claims: &Value,
    review: &super::GitReview,
    params: &Value,
    context: Option<super::ReviewDeliveryContext<'_>>,
) -> Option<String> {
    let files_named = params.get("files").and_then(Value::as_array).is_some();
    if !is_single_file_request(params, review, files_named) {
        return None;
    }
    let (_, evidence_summary) =
        super::render_worker_claims_at(claims, Some(&review.repo), Some(&review.candidate));
    if let Some(summary) = context.and_then(|context| context.evidence_summary) {
        let _ = summary.set(evidence_summary);
    }
    let source = super::claims_source(item_id, context);
    let claims_section = source.omitted(true);
    let full_body = full_single_file_body(review);
    let header_base = single_file_header_base(item_id, review, claims);
    let page = render_single_file_page(
        source.id,
        &review.files[0].path,
        &header_base,
        &full_body,
        &claims_section,
        params,
    );
    if let Some(slot) = context.and_then(|context| context.next_offset) {
        slot.set(page.next_offset);
    }
    // If metadata cannot fit beside this page, show just the page. A fallback
    // that names this same path would send the reader back to the same page.
    if let Some(slot) = context.and_then(|context| context.tool_fallback) {
        let _ = slot.set(page.text.clone());
    }
    Some(page.text)
}

/// Selection rendering with the single-file fast path.
///
/// Returns the paged single-file package when the request names exactly one
/// file, else the normal selection package.
pub(super) fn render_selection_or_single(
    item_id: &str,
    claims: &Value,
    review: &super::GitReview,
    params: &Value,
    budget_tokens: usize,
    files_named: bool,
    context: Option<super::ReviewDeliveryContext<'_>>,
) -> String {
    let single = try_render_package(item_id, claims, review, params, context);
    if let Some(rendered) = single {
        return rendered;
    }
    super::render_git_review_mode_with_internal_docs(
        item_id,
        claims,
        review,
        budget_tokens,
        false,
        files_named,
        context,
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    fn fixture_repo(label: &str) -> String {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let repo = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-single-file-{label}-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&repo).unwrap();
        let path = repo.to_string_lossy().into_owned();
        for args in [
            &["init", "-q"][..],
            &["config", "user.email", "review@example.invalid"],
            &["config", "user.name", "Review Fixture"],
            &["config", "commit.gpgsign", "false"],
        ] {
            super::super::git::git_text(&path, args).unwrap();
        }
        path
    }

    fn fixture_commit(repo: &str, message: &str) -> String {
        super::super::git::git_text(repo, &["add", "."]).unwrap();
        super::super::git::git_text(repo, &["commit", "-qm", message]).unwrap();
        super::super::git::git_text(repo, &["rev-parse", "HEAD"]).unwrap()
    }

    fn fixture_worktree(repo: &str, base: String) -> crate::worktree::TaskWorktree {
        let integration = format!("{repo}/.git/review-target");
        super::super::git::git_text(
            repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "review-target",
                &integration,
                &base,
            ],
        )
        .unwrap();
        let path = format!("{repo}/.git/review-worker");
        super::super::git::git_text(repo, &["worktree", "add", "-qb", "worker", &path, "HEAD"])
            .unwrap();
        let mut worker = crate::worktree::TaskWorktree::new(
            path,
            "worker".into(),
            base,
            integration,
            false,
            false,
            vec![],
        );
        worker.bind_git_and_protect().unwrap();
        worker
    }

    fn claims_with_checks() -> String {
        "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":80,\"least_confident\":[{\"path\":\"src/logic.rs\",\"hunk_or_symbol\":\"run\",\"why\":\"edge\"}],\"status\":\"completed\",\"changed_files\":[\"src/logic.rs\"],\"notes\":[\"implemented feature\"],\"verified\":[\"cargo nextest run -p pkg --lib passed\"]}</alfonso_background_result>".to_string()
    }

    #[test]
    fn delivery_review_single_file_375_lines_renders_its_diff() {
        let repo = fixture_repo("375");
        let path = "src/recorded_resume_tests.rs";
        std::fs::create_dir_all(format!("{repo}/src")).unwrap();
        std::fs::write(format!("{repo}/{path}"), "fn base() {}\n").unwrap();
        let base = fixture_commit(&repo, "base");
        let body = (0..375)
            .map(|line| format!("#[test] fn check_{line:03}() {{ assert!(true); }}\n"))
            .collect::<String>();
        std::fs::write(format!("{repo}/{path}"), format!("fn base() {{}}\n{body}")).unwrap();
        fixture_commit(&repo, "candidate");
        let worktree = fixture_worktree(&repo, base);
        let rendered = super::super::render_selected_review_package(
            "wi_single_375",
            Some(&claims_with_checks()),
            Some(&worktree),
            &json!({"delivery": "full", "files": [path]}),
        );
        std::fs::remove_dir_all(&repo).unwrap();
        let head = || rendered.lines().take(10).collect::<Vec<_>>().join("\n");
        assert!(
            !rendered.contains("PACKAGE NOT RENDERED"),
            "len {} head: {}",
            rendered.len(),
            head()
        );
        assert!(
            !rendered.contains("not rendered:"),
            "len {} head: {}",
            rendered.len(),
            head()
        );
        assert!(
            rendered.contains("1 files · +"),
            "len {} head: {}",
            rendered.len(),
            head()
        );
        assert!(
            rendered.contains("+#[test] fn check_000"),
            "len {} head: {}",
            rendered.len(),
            head()
        );
        assert!(
            rendered.contains("+#[test] fn check_374"),
            "len {} tail present? len {}",
            rendered.len(),
            rendered.len()
        );
        assert!(
            rendered.contains("DELIVERY wi_single_375"),
            "len {}",
            rendered.len()
        );
        assert!(rendered.contains("candidate "), "len {}", rendered.len());
        assert!(
            rendered.len() <= super::super::DELIVERY_REVIEW_BYTE_BUDGET,
            "{} bytes",
            rendered.len()
        );
    }

    #[test]
    fn delivery_review_single_file_over_budget_pages_with_continuation() {
        let repo = fixture_repo("paged");
        let path = "tests/big_check_tests.rs";
        std::fs::create_dir_all(format!("{repo}/tests")).unwrap();
        std::fs::write(format!("{repo}/{path}"), "fn base() {}\n").unwrap();
        let base = fixture_commit(&repo, "base");
        let body = (0..1200)
            .map(|line| format!("#[test] fn check_{line:04}() {{ assert_eq!({line}, {line}); }} // padding-{line:04}-{line:020}\n"))
            .collect::<String>();
        std::fs::write(format!("{repo}/{path}"), format!("fn base() {{}}\n{body}")).unwrap();
        fixture_commit(&repo, "candidate");
        let worktree = fixture_worktree(&repo, base);
        let first = super::super::render_selected_review_package(
            "wi_single_paged",
            Some(&claims_with_checks()),
            Some(&worktree),
            &json!({"delivery": "full", "files": [path]}),
        );
        let head = || first.lines().take(8).collect::<Vec<_>>().join("\n");
        assert!(
            !first.contains("PACKAGE NOT RENDERED"),
            "unexpected fallback len {} head: {}",
            first.len(),
            head()
        );
        assert!(
            !first.contains("not rendered:"),
            "len {} head: {}",
            first.len(),
            head()
        );
        assert!(
            first.contains("+#[test] fn check_0000"),
            "len {} head: {}",
            first.len(),
            head()
        );
        assert!(
            !first.contains("+#[test] fn check_1199"),
            "first page must omit the tail len {}",
            first.len()
        );
        assert!(first.contains("offset="), "len {}", first.len());
        assert!(
            first.contains("More lines follow. Next page:"),
            "len {}",
            first.len()
        );
        assert!(
            first.len() <= super::super::DELIVERY_REVIEW_BYTE_BUDGET,
            "{} bytes",
            first.len()
        );
        let offset = first
            .lines()
            .find(|line| line.contains("offset="))
            .and_then(|line| line.split("offset=").nth(1))
            .and_then(|tail| {
                tail.trim_end_matches(|c: char| !c.is_ascii_digit())
                    .parse::<usize>()
                    .ok()
            })
            .expect("continuation names the next line offset");
        assert!(offset > 0, "offset {offset}");
        // Follow continuations to the end: each page fits the budget, omits
        // PACKAGE NOT RENDERED, and the tail appears on a later page.
        let mut current_offset = offset;
        let mut saw_tail = false;
        for _ in 0..5 {
            let page = super::super::render_selected_review_package(
                "wi_single_paged",
                Some(&claims_with_checks()),
                Some(&worktree),
                &json!({"delivery": "full", "files": [path], "offset": current_offset}),
            );
            assert!(
                !page.contains("PACKAGE NOT RENDERED"),
                "paged len {} offset {current_offset}",
                page.len()
            );
            assert!(!page.contains("not rendered:"), "paged len {}", page.len());
            assert!(
                page.len() <= super::super::DELIVERY_REVIEW_BYTE_BUDGET,
                "{} bytes",
                page.len()
            );
            if page.contains("+#[test] fn check_1199") {
                saw_tail = true;
                assert!(
                    !page.contains("+#[test] fn check_0000"),
                    "tail page must start past the first"
                );
                break;
            }
            let next = page
                .lines()
                .find(|line| line.contains("offset="))
                .and_then(|line| line.split("offset=").nth(1))
                .and_then(|tail| {
                    tail.trim_end_matches(|c: char| !c.is_ascii_digit())
                        .parse::<usize>()
                        .ok()
                })
                .expect("middle pages name the next line offset");
            assert!(next > current_offset, "offset {current_offset} next {next}");
            current_offset = next;
        }
        std::fs::remove_dir_all(&repo).unwrap();
        assert!(
            saw_tail,
            "tail check_1199 never appeared after following continuations"
        );
    }

    #[test]
    fn delivery_review_pages_whole_hunks_before_splitting_lines() {
        let repo = fixture_repo("whole-hunks");
        let path = "launch.rs";
        let original: Vec<_> = (0..32)
            .map(|line| format!("// context {line:02}\n"))
            .collect();
        std::fs::write(format!("{repo}/{path}"), original.concat()).unwrap();
        let base = fixture_commit(&repo, "base");
        let mut changed = original;
        for (hunk, line) in [0, 12, 24].into_iter().enumerate() {
            changed[line] = (0..100)
                .map(|row| format!("// change-{hunk}-{row:02} {}\n", "x".repeat(210)))
                .collect();
        }
        std::fs::write(format!("{repo}/{path}"), changed.concat()).unwrap();
        let candidate = fixture_commit(&repo, "candidate");
        let range = format!("{base}..{candidate}");
        let worktree = fixture_worktree(&repo, base);
        let render = |offset| {
            super::super::render_selected_review_package(
                "wi_whole_hunks",
                None,
                Some(&worktree),
                &json!({"delivery":"full", "range":range, "files":[path], "offset":offset}),
            )
        };
        let first = render(0);
        assert!(first.contains("+// change-0-99") && first.contains("+// change-1-99"));
        assert!(
            !first.contains("+// change-2-00"),
            "first page split a hunk that fits on its own"
        );
        let offset = first
            .lines()
            .last()
            .unwrap()
            .rsplit_once("offset=")
            .unwrap()
            .1
            .trim_end_matches(')')
            .parse::<usize>()
            .unwrap();
        let second = render(offset);
        std::fs::remove_dir_all(&repo).unwrap();
        assert!(second.split_once("\n\n").unwrap().1.starts_with("    @@"));
        assert!(second.contains("+// change-2-00") && second.contains("+// change-2-99"));
        assert!(!second.contains("+// change-1-99") && !second.contains("Next page:"));
    }

    #[test]
    fn delivery_review_refuses_one_line_that_cannot_fit_without_retrying() {
        let diff = format!("    @@ -0,0 +1 @@\n    +{}", "\\".repeat(40_000));
        let page = super::render_single_file_page(
            "wi_wide_line",
            "wide.rs",
            "DELIVERY wi_wide_line · ~",
            &diff,
            "Worker claims omitted.",
            &json!({"offset": 1}),
        );
        assert!(page
            .text
            .contains("Rendered diff line 2 of 2 in \"wide.rs\" does not fit"));
        assert!(!page.text.contains("work(") && !page.text.contains("PACKAGE NOT RENDERED"));
    }

    #[test]
    fn delivery_review_pages_new_file_with_long_claims_without_retrying_same_selection() {
        use crate::tool_result_pages::{result, PAGE_BYTES};

        let repo = fixture_repo("new-swift");
        std::fs::write(format!("{repo}/README.md"), "App\n").unwrap();
        let base = fixture_commit(&repo, "base");
        let path = "AlfonsoTests/ReturningSignInTests.swift";
        let literal = r#"\\\""#.repeat(36);
        let body: String = (0..637)
            .map(|line| format!("    let marker_{line:03} = \"{literal}\"\n"))
            .collect();
        let path_claims = (0..900)
            .map(|line| format!("path/{line:03}/{}", "dirty".repeat(16)))
            .collect::<Vec<_>>();
        let claims = format!(
            "<alfonso_background_result>{}</alfonso_background_result>",
            json!({
                "changed_files": [path],
                "verified": [format!("long check {}", "checked ".repeat(10_000))],
                "stray_dirty_paths": path_claims,
            })
        );
        std::fs::create_dir_all(format!("{repo}/AlfonsoTests")).unwrap();
        std::fs::write(format!("{repo}/{path}"), &body).unwrap();
        let candidate = fixture_commit(&repo, "add test file");
        let range = format!("{base}..{candidate}");
        let worktree = fixture_worktree(&repo, base);

        let request_at = |offset| {
            format!(
            "work(action=\"show\", id=\"bg_new_swift\", delivery=\"full\", range=\"{range}\", paths=[\"{path}\"], offset={offset})"
        )
        };
        let mut offset = 0;
        let mut added = Vec::new();
        for _ in 0..10 {
            let fallback = std::cell::OnceCell::new();
            let page = super::super::render_selected_review_package_with_checkout_and_internal_docs(
                "wi_new_swift",
                Some(&claims),
                Some(&worktree),
                &json!({"delivery": "full", "files": [path], "range": range, "offset": offset}),
                "bg_new_swift",
                None,
                false,
                "[]",
                None,
                Some(&fallback),
                None,
                None,
                None,
                None,
            );
            assert!(page.contains("1 files · +637/-0"));
            assert!(!page.contains("PACKAGE NOT RENDERED"));
            assert!(page.contains(r#""id":"bg_new_swift","offset":0"#));
            assert!(!page.contains("Worker claims shortened:"));
            assert!(!page.contains("long check"));
            assert!(
                fallback.get() == Some(&page),
                "fallback must return the diff page, not another call for the same file"
            );
            let packet = result(page.clone(), None, None);
            assert!(
                packet.to_string().len() <= PAGE_BYTES,
                "escaped diff page must fit the transport"
            );
            added.extend(
                page.lines()
                    .filter_map(|line| line.strip_prefix("    +    let "))
                    .map(str::to_owned),
            );
            let Some(next) = page
                .lines()
                .last()
                .and_then(|line| line.strip_prefix("More lines follow. Next page: "))
            else {
                break;
            };
            assert_ne!(next, request_at(offset), "continuation repeats its request");
            let next_offset = next
                .rsplit_once("offset=")
                .unwrap()
                .1
                .trim_end_matches(')')
                .parse::<usize>()
                .unwrap();
            assert!(next_offset > offset);
            assert_eq!(next, request_at(next_offset));
            offset = next_offset;
        }
        std::fs::remove_dir_all(&repo).unwrap();
        let expected = body
            .lines()
            .map(|line| line.strip_prefix("    let ").unwrap())
            .collect::<Vec<_>>();
        assert!(offset > 0);
        assert!(
            added.iter().map(String::as_str).eq(expected),
            "expected all 637 added lines once, saw {}",
            added.len()
        );
    }

    #[test]
    fn delivery_review_paths_read_omits_claims_while_full_read_keeps_them() {
        let repo = fixture_repo("claims");
        let path = "src/logic.rs";
        std::fs::create_dir_all(format!("{repo}/src")).unwrap();
        std::fs::write(format!("{repo}/{path}"), "fn before() {}\n").unwrap();
        let base = fixture_commit(&repo, "base");
        std::fs::write(format!("{repo}/{path}"), "fn after() {}\n").unwrap();
        fixture_commit(&repo, "candidate");
        let worktree = fixture_worktree(&repo, base);
        let full = super::super::render_selected_review_package(
            "wi_claims",
            Some(&claims_with_checks()),
            Some(&worktree),
            &json!({"delivery": "full"}),
        );
        let targeted = super::super::render_selected_review_package(
            "wi_claims",
            Some(&claims_with_checks()),
            Some(&worktree),
            &json!({"delivery": "full", "files": [path]}),
        );
        std::fs::remove_dir_all(&repo).unwrap();
        let full_head = || full.lines().take(12).collect::<Vec<_>>().join("\n");
        let targeted_head = || targeted.lines().take(12).collect::<Vec<_>>().join("\n");
        assert!(
            full.contains("[4 WORKER CLAIMS]"),
            "full len {} head: {}",
            full.len(),
            full_head()
        );
        assert!(
            full.contains("summary: implemented feature"),
            "full len {} head: {}",
            full.len(),
            full_head()
        );
        assert!(
            !targeted.contains("[4 WORKER CLAIMS]"),
            "targeted len {} head: {}",
            targeted.len(),
            targeted_head()
        );
        assert!(
            !targeted.contains("verified[1]"),
            "targeted len {}",
            targeted.len()
        );
        assert!(
            !targeted.contains("least_confident[1]"),
            "targeted len {}",
            targeted.len()
        );
        assert!(
            !targeted.contains("Worker claims shortened:"),
            "targeted len {}",
            targeted.len()
        );
        assert!(
            targeted.contains(r#"{"action":"show","delivery":"full","id":"wi_claims","offset":0}"#),
            "targeted len {}",
            targeted.len()
        );
        for (label, rendered) in [("full", &full), ("targeted", &targeted)] {
            assert!(
                rendered.contains("DELIVERY wi_claims"),
                "{label} len {}",
                rendered.len()
            );
            assert!(
                rendered.contains("candidate "),
                "{label} len {}",
                rendered.len()
            );
            assert!(rendered.contains("tree "), "{label} len {}", rendered.len());
        }
        assert!(
            targeted.contains("+fn after()"),
            "targeted len {} head: {}",
            targeted.len(),
            targeted_head()
        );
    }

    #[test]
    fn delivery_review_long_claims_leave_room_for_three_small_diffs() {
        let repo = fixture_repo("long-claims");
        let paths = ["alpha.rs", "beta.rs", "gamma.rs"];
        for path in paths {
            std::fs::write(format!("{repo}/{path}"), "fn before() {}\n").unwrap();
        }
        let base = fixture_commit(&repo, "base");
        for path in paths {
            let name = path.strip_suffix(".rs").unwrap();
            std::fs::write(format!("{repo}/{path}"), format!("fn {name}() {{}}\n")).unwrap();
        }
        fixture_commit(&repo, "candidate");
        let worktree = fixture_worktree(&repo, base);
        let checks = (0..100)
            .map(|index| format!("check {index:02} passed {}", "é".repeat(400)))
            .collect::<Vec<_>>();
        let claims = format!(
            "<alfonso_background_result>{}</alfonso_background_result>",
            json!({"changed_files": paths, "notes": ["checked three files"], "verified": checks})
        );
        assert!(claims.len() > 64 * 1024);
        let render = |params| {
            super::super::render_selected_review_package_with_checkout_and_internal_docs(
                "wi_long_claims",
                Some(&claims),
                Some(&worktree),
                &params,
                "bg_long_claims",
                None,
                false,
                "[]",
                None,
                Some(&std::cell::OnceCell::new()),
                None,
                None,
                None,
                None,
            )
        };
        let targeted = render(json!({"delivery": "full", "files": paths}));
        let full = render(json!({"delivery": "full"}));
        for (label, text) in [("selected", &targeted), ("unfiltered", &full)] {
            assert!(!text.contains("PACKAGE NOT RENDERED"), "{label}");
            for hunk in ["+fn alpha()", "+fn beta()", "+fn gamma()"] {
                assert!(text.contains(hunk), "{label}: missing {hunk}");
            }
        }
        let expected =
            super::super::render_worker_claims(&super::super::delivery_claims(Some(&claims)));
        assert!(!targeted.contains("Worker claims shortened:"));
        assert!(targeted
            .contains(r#"{"action":"show","delivery":"full","id":"bg_long_claims","offset":0}"#));

        let claims_start = full.find("[4 WORKER CLAIMS]").unwrap();
        let (prefix, notice) = full[claims_start..]
            .split_once("\nWorker claims shortened: ")
            .unwrap();
        assert!(expected.starts_with(prefix));
        assert!(!prefix.is_empty());
        let mut offset = prefix.len();
        let mut recovered = prefix.to_owned();
        assert!(notice.starts_with(&format!(
            "{} bytes left out; read the rest with offset {offset}",
            expected.len() - offset
        )));
        for _ in 0..10 {
            let page = render(json!({"delivery": "full", "offset": offset}));
            let shown = crate::work_view_render::dispatch(
                "work.render_show",
                &json!({
                    "delivery": "full", "offset": offset, "now_ms": 0,
                    "value": {"item": {"title": "Review work"}, "deliveryReview": page},
                }),
            )
            .unwrap();
            assert!(
                shown["rendered_text"].as_str() == Some(page.as_str()),
                "render.show added content to the claims page"
            );
            assert!(!page.contains("[3 CHANGED LOGIC]"));
            let (excerpt, next) = page
                .split_once("\nWorker claims shortened: ")
                .unwrap_or((&page, ""));
            assert!(!excerpt.is_empty());
            recovered.push_str(excerpt);
            offset += excerpt.len();
            if next.is_empty() {
                break;
            }
            assert!(next.starts_with(&format!(
                "{} bytes left out; read the rest with offset {offset}",
                expected.len() - offset
            )));
        }
        std::fs::remove_dir_all(&repo).unwrap();
        assert!(
            recovered == expected,
            "claims did not round-trip: recovered {} of {} bytes",
            recovered.len(),
            expected.len()
        );
    }
}
