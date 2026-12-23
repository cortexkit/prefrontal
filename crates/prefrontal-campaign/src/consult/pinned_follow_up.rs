//! Follow-up evidence from immutable git objects and frozen includes, never live files.

use prefrontal_process::Command;
use std::collections::BTreeMap;
use std::path::{Component, Path};

use prefrontal_core::consult::{
    evidence_source_fingerprint, DiffHunkRange, EvidenceDraft, EvidenceRequestType,
    ResolvedRequestKind, MAX_READ_HARD_LINE_CEILING,
};
use prefrontal_core::evidence::types::{
    EvidencePayload, EvidenceSource, EvidenceUnitDraft, GitFactEvidence, GitFactKind, LineRange,
    SearchLane, SearchTraceEvidence, SnippetEvidence,
};
use serde_json::json;
use sha2::{Digest, Sha256};

/// A follow-up request in the exact shape a panel member submits: every key the
/// `athena.panel_member` submit schema requires, with the legacy `target` empty and the
/// unused members null. Seats are told they can submit a returned continuation or
/// alternative unchanged, and a seat whose route cannot constrain its output to the
/// schema copies what it is shown. Broca still validates that submission against the
/// schema afterwards, and core refuses the whole verdict when a request lacks a key.
pub fn submittable_request(request_type: &str, address: serde_json::Value) -> serde_json::Value {
    json!({"type": request_type, "address": address, "target": "", "scope": null,
        "priority": "blocking", "expected_discriminant": null, "max_tokens": null})
}

pub fn capabilities(byte_limit: usize) -> serde_json::Value {
    json!({"backend": "pinned_git_objects", "effectiveUnitByteLimit": byte_limit,
        "budgetMeasure": "serialized evidence unit UTF-8 bytes, including metadata and escaping",
        "forms": [
            submittable_request("read", json!({"path":"crates/ledger.rs", "start_line":397, "end_line":900})),
            submittable_request("expand_around", json!({"path":"crates/ledger.rs", "start_line":397, "end_line":900})),
            submittable_request("follow_symbol", json!({"path":"crates/ledger.rs", "symbol":"reset_lineage"})),
            submittable_request("search", json!({"lane":"lexical", "query":"raw_history", "path_filter":"crates", "offset":0})),
            submittable_request("search", json!({"lane":"regex", "query":"reset_lineage", "path_filter":"crates", "offset":0})),
            submittable_request("outline", json!({"path":"crates"})),
            submittable_request("git", json!({"fact":"diff", "git_ref":"HEAD~1..HEAD", "path":null})),
            submittable_request("git", json!({"fact":"diff", "git_ref":"HEAD~1..HEAD", "path":"crates/ledger.rs", "hunks":{"from":1,"to":3}}))
        ], "unsupported": ["callgraph", "zoom", "file_symbol_outline", "semantic_search"]})
}

fn unsupported(kind: &ResolvedRequestKind) -> String {
    format!("unsupported_pinned_kind: {kind:?}; no semantic relations were inferred. Supported alternative: {}",
        supported_alternative(kind))
}

pub fn supported_alternative(kind: &ResolvedRequestKind) -> serde_json::Value {
    submittable_request(
        "search",
        json!({"lane":"lexical", "query": match kind {
            ResolvedRequestKind::Callgraph {symbol, ..} => symbol.rsplit('#').next().unwrap_or(symbol),
            ResolvedRequestKind::Symbol {symbol, ..} | ResolvedRequestKind::NeedsSearchResolution {symbol, ..} => symbol,
            ResolvedRequestKind::Search {query, ..} => query,
            _ => "identifier"
        }, "path_filter":null, "offset":0}),
    )
}

fn serialize(mut unit: EvidenceUnitDraft, sha: &str) -> Result<EvidenceDraft, String> {
    unit.fill_derived_fields(sha);
    let unit_json = serde_json::to_string(&unit).map_err(|error| error.to_string())?;
    let value = serde_json::from_str(&unit_json).map_err(|error| error.to_string())?;
    Ok(EvidenceDraft {
        kind: unit.kind().into(),
        source_fingerprint: evidence_source_fingerprint(&value)?,
        unit_json,
    })
}

// Size the actual wire unit, not source bytes: JSON escaping and provenance count too.
fn fitting_page(
    count: usize,
    byte_limit: usize,
    mut build: impl FnMut(usize) -> Result<EvidenceDraft, String>,
) -> Result<Option<(usize, EvidenceDraft)>, String> {
    let mut low = 1;
    let mut high = count;
    let mut best = None;
    while low <= high {
        let mid = low + (high - low) / 2;
        let page = build(mid)?;
        if page.unit_json.len() <= byte_limit {
            best = Some((mid, page));
            low = mid + 1;
        } else {
            high = mid - 1;
        }
    }
    // The final page drops its continuation metadata and can fit even if its predecessor cannot.
    let full = build(count)?;
    if full.unit_json.len() <= byte_limit {
        return Ok(Some((count, full)));
    }
    Ok(best)
}

fn metadata_budget_error(byte_limit: usize) -> String {
    format!("page_metadata_exceeds_budget: this item's evidence metadata and truncation marker alone exceed the {byte_limit}-byte page budget, so no text from it fits on any page")
}

// Truncation is the last resort for one line, never a reason to discard a page.
// Search character boundaries while measuring the escaped, serialized wire unit.
fn truncated_line(
    line: &str,
    byte_limit: usize,
    mut build: impl FnMut(&str) -> Result<EvidenceDraft, String>,
) -> Result<EvidenceDraft, String> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    let boundaries = line.char_indices().map(|(n, _)| n).collect::<Vec<_>>();
    if let Some((_, page)) = fitting_page(boundaries.len(), byte_limit, |count| {
        let end = boundaries.get(count).copied().unwrap_or(line.len());
        build(&format!(
            "{}[line truncated; the full line is {} bytes]\n",
            &line[..end],
            line.len()
        ))
    })? {
        return Ok(page);
    }
    let page = build(&format!(
        "[line truncated; the full line is {} bytes]\n",
        line.len()
    ))?;
    if page.unit_json.len() <= byte_limit {
        Ok(page)
    } else {
        Err(metadata_budget_error(byte_limit))
    }
}

fn largest_page(
    lines: &[String],
    byte_limit: usize,
    mut build: impl FnMut(usize, &str, bool) -> Result<EvidenceDraft, String>,
) -> Result<EvidenceDraft, String> {
    if let Some((_, page)) = fitting_page(lines.len(), byte_limit, |count| {
        build(count, &lines[..count].concat(), false)
    })? {
        return Ok(page);
    }
    let first = lines
        .first()
        .ok_or_else(|| metadata_budget_error(byte_limit))?;
    truncated_line(first, byte_limit, |text| build(1, text, true))
}

struct DiffHunk {
    header: String,
    lines: Vec<String>,
}

fn diff_hunks(text: &str) -> Vec<DiffHunk> {
    let mut hunks: Vec<DiffHunk> = Vec::new();
    let mut pending_headers = String::new();
    // Keep header-only changes (renames, mode changes, binary files) with the
    // next text hunk, or the final hunk if no text hunk follows them.
    let mut files: Vec<Vec<String>> = Vec::new();
    for line in text.split_inclusive('\n') {
        if files.is_empty() || line.starts_with("diff --git ") {
            files.push(Vec::new());
        }
        files.last_mut().unwrap().push(line.into());
    }
    for lines in files {
        let starts = lines
            .iter()
            .enumerate()
            .filter_map(|(n, line)| line.starts_with("@@ ").then_some(n))
            .collect::<Vec<_>>();
        let Some(first) = starts.first().copied() else {
            pending_headers.push_str(&lines.concat());
            continue;
        };
        let header = lines[..first].concat();
        for (n, start) in starts.iter().copied().enumerate() {
            let end = starts.get(n + 1).copied().unwrap_or(lines.len());
            hunks.push(DiffHunk {
                header: if n == 0 {
                    format!("{}{header}", std::mem::take(&mut pending_headers))
                } else {
                    header.clone()
                },
                lines: lines[start..end].to_vec(),
            });
        }
    }
    if let Some(last) = hunks.last_mut() {
        last.lines
            .extend(pending_headers.split_inclusive('\n').map(str::to_owned));
    } else if !pending_headers.is_empty() {
        // A diff consisting only of file metadata still needs a pageable section.
        hunks.push(DiffHunk {
            header: String::new(),
            lines: pending_headers
                .split_inclusive('\n')
                .map(str::to_owned)
                .collect(),
        });
    }
    hunks
}

fn diff_page(
    text: &str,
    sha: &str,
    args: serde_json::Value,
    requested: Option<&DiffHunkRange>,
    byte_limit: usize,
) -> Result<EvidenceDraft, String> {
    let hunks = diff_hunks(text);
    let total = hunks.len();
    let from = requested.map_or(1, |page| page.from as usize);
    let to = requested.map_or(total, |page| page.to as usize).min(total);
    let offset = requested.map_or(0, |page| page.offset);
    if requested.is_some_and(|page| page.from == 0 || page.from > page.to)
        || (requested.is_some() && (from > total || offset >= hunks[from - 1].lines.len()))
    {
        return Err(
            format!("invalid_diff_hunks: the requested hunks are outside this diff, which has {total} hunks; ask for hunks between 1 and {total}"),
        );
    }
    let resolved_range = format!(
        "{}..{}",
        args["base"].as_str().unwrap(),
        args["tip"].as_str().unwrap()
    );
    let build = |last: usize, end_offset: usize, body: &str| {
        let next = if last == 0 {
            None
        } else if end_offset < hunks[last - 1].lines.len() {
            Some(DiffHunkRange {
                from: last as u32,
                to: to as u32,
                offset: end_offset,
            })
        } else if last < to {
            Some(DiffHunkRange {
                from: last as u32 + 1,
                to: to as u32,
                offset: 0,
            })
        } else {
            None
        };
        let mut args = args.clone();
        args["hunks"] = if last == 0 {
            serde_json::Value::Null
        } else {
            json!({"from":from,"to":last,"offset":offset,"endOffset":end_offset})
        };
        args["totalHunks"] = json!(total);
        args["effectiveUnitByteLimit"] = json!(byte_limit);
        args["continuation"] = next
            .as_ref()
            .map(|page| {
                submittable_request(
                    "git",
                    json!({"fact":"diff","git_ref":resolved_range,"path":args["path"],"hunks":page}),
                )
            })
            .unwrap_or(serde_json::Value::Null);
        args["pageNote"] = json!(match next.as_ref() {
            Some(page) => format!(
                "Diff page with hunks {from} to {last} of {total}. The next page starts at hunk {}; submit the continuation request to read it.",
                page.from
            ),
            None => format!("Diff page with hunks {from} to {last} of {total}. This is the last page."),
        });
        serialize(
            EvidenceUnitDraft {
                payload: EvidencePayload::GitFact(GitFactEvidence {
                    fact: GitFactKind::Diff,
                    ref_: resolved_range.clone(),
                    path: args["path"].as_str().map(str::to_owned),
                    // Diff citations use hunk ordinals; offsets disambiguate split hunks.
                    line_range: (last > 0).then_some(LineRange {
                        start_line: from as u32,
                        end_line: last as u32,
                    }),
                    text: body.into(),
                }),
                source: EvidenceSource {
                    tool: "git_diff".into(),
                    args,
                },
                gathered_at_git_head: sha.into(),
                supersedes: vec![],
            },
            sha,
        )
    };
    if total == 0 {
        let lines = text
            .split_inclusive('\n')
            .map(str::to_owned)
            .collect::<Vec<_>>();
        return largest_page(&lines, byte_limit, |_, body, _| build(0, 0, body));
    }
    let render = |last: usize| {
        let mut body = String::new();
        let mut previous_header = None;
        for (n, hunk) in hunks.iter().enumerate().take(last).skip(from - 1) {
            if previous_header != Some(&hunk.header) {
                body.push_str(&hunk.header);
                previous_header = Some(&hunk.header);
            }
            if n == from - 1 && offset > 0 {
                body.push_str(&hunk.lines[0]);
            }
            body.push_str(&hunk.lines[if n == from - 1 { offset } else { 0 }..].concat());
        }
        body
    };
    // Prefer whole hunks. Only split a hunk if even the first remaining hunk
    // cannot fit, so normal continuations always start at a hunk boundary.
    if let Some((_, page)) = fitting_page(to - from + 1, byte_limit, |count| {
        let last = from + count - 1;
        build(last, hunks[last - 1].lines.len(), &render(last))
    })? {
        return Ok(page);
    }
    let hunk = &hunks[from - 1];
    largest_page(&hunk.lines[offset..], byte_limit, |count, body, _| {
        let context = if offset > 0 {
            hunk.lines[0].as_str()
        } else {
            ""
        };
        build(
            from,
            offset + count,
            &format!("{}{context}{body}", hunk.header),
        )
    })
}

fn relative_path(repository: &Path, path: &str) -> Result<String, String> {
    let path = Path::new(path);
    let path = if path.is_absolute() {
        path.strip_prefix(repository)
            .map_err(|_| "path is outside the pinned repository")?
    } else {
        path
    };
    if path
        .components()
        .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return Err("path escapes the pinned repository".into());
    }
    Ok(path
        .components()
        .filter_map(|part| match part {
            Component::Normal(part) => Some(part.to_string_lossy()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/"))
}

fn git(repository: &Path, args: &[&str], empty_ok: bool) -> Result<String, String> {
    let output = Command::git()
        .current_dir(repository)
        .args(args)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() && !(empty_ok && output.status.code() == Some(1)) {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    if output.stdout.contains(&0) {
        return Err("binary git object cannot be served as text evidence".into());
    }
    String::from_utf8(output.stdout).map_err(|_| "git object is not UTF-8 text".into())
}

fn range_commits(
    repository: &Path,
    sha: &str,
    range: &str,
    named_evidence: &str,
) -> Result<(String, String), String> {
    let (base, tip) = range
        .split_once("..")
        .ok_or("diff requires a base..tip commit range")?;
    if base.is_empty() || tip.is_empty() || tip.contains("..") {
        return Err("diff requires a two-dot commit range with both endpoints".into());
    }
    let resolve = |reference: &str| {
        let reference = reference.trim();
        let pinned = super::partition_scope::pinned_head_revision(reference, sha);
        prefrontal_base::worktree::repository_ref_sha(
            &repository.to_string_lossy(),
            pinned.as_deref().unwrap_or(reference),
        )
        .map_err(|error| error.to_string())
    };
    let base_sha = resolve(base)?;
    let tip_sha = resolve(tip)?;
    let named = named_evidence
        .split(|ch: char| !(ch.is_ascii_alphanumeric() || "._/-".contains(ch)))
        .any(|token| token == range);
    // A named review range may include a branch outside the pin's ancestry. Otherwise
    // both endpoints must be ancestors, so follow-ups cannot drift into newer code.
    if !named {
        for commit in [&base_sha, &tip_sha] {
            let output = Command::git()
                .current_dir(repository)
                .args(["merge-base", "--is-ancestor", commit, sha])
                .output()
                .map_err(|error| error.to_string())?;
            if !output.status.success() {
                return Err(format!("diff endpoint {commit} is not reachable from pin {sha}; request the consult's named range"));
            }
        }
    }
    Ok((base_sha, tip_sha))
}

fn text_symbol_lookup(
    repository: &Path,
    sha: &str,
    symbol: &str,
    path: &str,
    includes: &BTreeMap<String, String>,
) -> Result<String, String> {
    if symbol.is_empty()
        || !symbol
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        || symbol.as_bytes()[0].is_ascii_digit()
    {
        return Err(
            "symbol must be a plain identifier; use a regex search for other spellings".into(),
        );
    }
    let path = relative_path(repository, path)?;
    // References can live outside the requested file, and an import may point to a
    // definition elsewhere in the tree. Keep the origin as a ranking hint, not a fence.
    let mut hits = git(
        repository,
        &[
            "grep",
            "--no-color",
            "-n",
            "-I",
            "-w",
            "-F",
            "-e",
            symbol,
            sha,
            "--",
        ],
        true,
    )?;
    hits.push_str(&include_matches(
        includes,
        sha,
        &format!(r"\b{symbol}\b"),
        true,
        None,
    )?);
    let mut definitions = Vec::new();
    let mut references = Vec::new();
    for hit in hits.lines() {
        let mut fields = hit.splitn(4, ':');
        let _ = fields.next();
        let file = fields.next().unwrap_or("");
        let _ = fields.next();
        let text = fields.next().unwrap_or("");
        let keywords: &[&str] = match Path::new(file)
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("")
        {
            "swift" => &[
                "func",
                "class",
                "struct",
                "enum",
                "protocol",
                "typealias",
                "let",
                "var",
            ],
            "rs" => &[
                "fn", "struct", "enum", "trait", "type", "const", "static", "mod",
            ],
            "py" => &["def", "class"],
            "go" => &["func", "type", "var", "const"],
            "ts" | "tsx" | "js" | "jsx" => &[
                "function",
                "class",
                "interface",
                "type",
                "const",
                "let",
                "var",
            ],
            _ => &["class", "struct", "enum", "interface"],
        };
        let words = text
            .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            .filter(|word| !word.is_empty())
            .collect::<Vec<_>>();
        let declaration = words
            .windows(2)
            .any(|pair| keywords.contains(&pair[0]) && pair[1] == symbol)
            || (matches!(
                Path::new(file).extension().and_then(|ext| ext.to_str()),
                Some("ts" | "tsx" | "js" | "jsx")
            ) && text
                .trim_start()
                .strip_prefix(symbol)
                .is_some_and(|rest| rest.starts_with('(') && rest.contains('{')));
        if declaration {
            definitions.push(hit);
        } else {
            references.push(hit);
        }
    }
    definitions.sort_by_key(|hit| !hit.starts_with(&format!("{sha}:{path}:")));
    references.sort_by_key(|hit| !hit.starts_with(&format!("{sha}:{path}:")));
    Ok(format!("Text-based symbol lookup at {sha} (not semantic analysis)\nDefinitions (heuristic):\n{}\nReferences:\n{}\n", definitions.join("\n"), references.join("\n")))
}

fn include_matches(
    includes: &BTreeMap<String, String>,
    sha: &str,
    query: &str,
    regex: bool,
    path_filter: Option<&str>,
) -> Result<String, String> {
    if includes.is_empty() {
        return Ok(String::new());
    }
    let pattern = regex
        .then(|| regex::Regex::new(query))
        .transpose()
        .map_err(|error| format!("the search pattern isn't a valid regular expression for the attached files: {error}"))?;
    let mut hits = String::new();
    for (path, source) in includes {
        if path_filter.is_some_and(|filter| {
            !filter.is_empty() && path != filter && !Path::new(path).starts_with(filter)
        }) {
            continue;
        }
        for (index, line) in source.lines().enumerate() {
            if pattern
                .as_ref()
                .map_or_else(|| line.contains(query), |pattern| pattern.is_match(line))
            {
                hits.push_str(&format!("{sha}:{path}:{}:{line}\n", index + 1));
            }
        }
    }
    Ok(hits)
}

fn with_include_provenance(
    mut args: serde_json::Value,
    digests: &BTreeMap<String, String>,
) -> serde_json::Value {
    if !digests.is_empty() {
        args["frozenIncludes"] = json!(digests);
    }
    args
}

pub fn execute(
    repository: &Path,
    revision: &str,
    kind: &ResolvedRequestKind,
    max_tokens: usize,
    named_evidence: &str,
) -> Result<Vec<EvidenceDraft>, String> {
    execute_with_includes(
        repository,
        revision,
        kind,
        max_tokens,
        named_evidence,
        &BTreeMap::new(),
    )
}

pub fn execute_with_includes(
    repository: &Path,
    revision: &str,
    kind: &ResolvedRequestKind,
    max_tokens: usize,
    named_evidence: &str,
    frozen_includes: &BTreeMap<String, String>,
) -> Result<Vec<EvidenceDraft>, String> {
    let result = (|| {
        // Resolve once to a commit ID so even a moving branch cannot mix revisions.
        let sha =
            prefrontal_base::worktree::repository_ref_sha(&repository.to_string_lossy(), revision)
                .map_err(|error| error.to_string())?;
        // A pinned blob always wins, even when an include overlays its checkout path.
        // Only durable includes absent from the pinned tree supplement Git reads.
        let mut includes = BTreeMap::new();
        for (path, text) in frozen_includes {
            let path = relative_path(repository, path)?;
            if git(repository, &["ls-tree", &sha, "--", &path], false)?.is_empty() {
                includes.insert(path, text.clone());
            }
        }
        let include_digests = includes
            .iter()
            .map(|(path, text)| {
                (
                    path.clone(),
                    format!("{:x}", Sha256::digest(text.as_bytes())),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let (payload, tool, args) = match kind {
            ResolvedRequestKind::Read {
                path,
                start_line,
                end_line,
            } => {
                let path = relative_path(repository, path)?;
                let object = format!("{sha}:{path}");
                let mode = git(repository, &["ls-tree", &sha, "--", &path], false)?;
                let frozen = includes.get(&path);
                if mode.is_empty() && frozen.is_none() {
                    return Err(format!(
                        "read {path}: not in the repository at the pinned commit {sha}; pin a commit that has it, or name an untracked or ignored file in evidence.include"
                    ));
                }
                if !mode.starts_with("100") && frozen.is_none() {
                    return Err(format!(
                        "read {path}: at the pinned commit {sha} this path is a directory, symlink or submodule, not a regular file"
                    ));
                }
                let source = match frozen {
                    Some(text) => text.clone(),
                    None => git(repository, &["show", &object], false)?,
                };
                let total = source.lines().count() as u32;
                let end = (*end_line)
                    .min(total)
                    .min(start_line.saturating_add(MAX_READ_HARD_LINE_CEILING.saturating_sub(1)));
                if *start_line == 0 || end < *start_line {
                    return Err(format!(
                        "read {path}:{start_line}-{end_line}: outside {total} lines at {sha}"
                    ));
                }
                let lines = source
                    .lines()
                    .enumerate()
                    .skip((*start_line - 1) as usize)
                    .take((end - start_line + 1) as usize)
                    .map(|(_, line)| format!("{line}\n"))
                    .collect::<Vec<_>>();
                let draft = largest_page(
                    &lines,
                    max_tokens.saturating_mul(3),
                    |count, text, line_truncated| {
                        let end = start_line + count as u32 - 1;
                        let requested_end = (*end_line).min(total);
                        let mut omitted = Vec::new();
                        if *start_line > 1 {
                            omitted.push(LineRange {
                                start_line: 1,
                                end_line: start_line - 1,
                            });
                        }
                        if end < total {
                            omitted.push(LineRange {
                                start_line: end + 1,
                                end_line: total,
                            });
                        }
                        let continuation = (end < requested_end).then(|| {
                            submittable_request(
                                "read",
                                json!({"path":path, "start_line":end+1, "end_line":requested_end}),
                            )
                        });
                        serialize(
                            EvidenceUnitDraft {
                                payload: EvidencePayload::Snippet(SnippetEvidence {
                                    path: path.clone(),
                                    lang: String::new(),
                                    start_line: *start_line,
                                    end_line: end,
                                    content_sha256: String::new(),
                                    text: text
                                        .lines()
                                        .enumerate()
                                        .map(|(index, line)| {
                                            format!("{}: {line}\n", *start_line as usize + index)
                                        })
                                        .collect(),
                                    file_total_lines: total,
                                    complete: Some(
                                        *start_line == 1 && end == total && !line_truncated,
                                    ),
                                    truncated: end < requested_end || line_truncated,
                                    omitted_line_ranges: omitted,
                                    source_sha256: Some(format!(
                                        "{:x}",
                                        Sha256::digest(source.as_bytes())
                                    )),
                                }),
                                source: EvidenceSource {
                                    tool: if frozen.is_some() {
                                        "frozen_include"
                                    } else {
                                        "git_show"
                                    }
                                    .into(),
                                    args: json!({"path":path,"ref":sha,"startLine":start_line,"endLine":end,
                            "effectiveUnitByteLimit":max_tokens.saturating_mul(3),"requestedEndLine":end_line,"continuation":continuation}),
                                },
                                gathered_at_git_head: sha.clone(),
                                supersedes: vec![],
                            },
                            &sha,
                        )
                    },
                )?;
                return Ok(vec![draft]);
            }
            ResolvedRequestKind::Search {
                lane,
                query,
                path_filter,
                offset,
            } => {
                let (flag, lane) = match lane.as_str() {
                    "lexical" => ("-F", SearchLane::Lexical),
                    "regex" => ("-E", SearchLane::Regex),
                    _ => return Err(format!("unsupported_pinned_lane: search lane {lane} cannot run at ref {sha}; use search with lane=regex (a pattern search) or lane=lexical and a literal identifier at this ref")),
                };
                let path = path_filter
                    .as_deref()
                    .map(|path| relative_path(repository, path))
                    .transpose()?;
                let mut command = vec![
                    "grep",
                    "--no-color",
                    "-n",
                    "-I",
                    flag,
                    "-e",
                    query,
                    &sha,
                    "--",
                ];
                if let Some(path) = &path {
                    command.push(path);
                }
                let mut matches = git(repository, &command, true)?;
                matches.push_str(&include_matches(
                    &includes,
                    &sha,
                    query,
                    flag == "-E",
                    path.as_deref(),
                )?);
                let hits = matches
                    .lines()
                    .map(|line| format!("{line}\n"))
                    .collect::<Vec<_>>();
                let backend = if includes.is_empty() {
                    "git object search"
                } else {
                    "git object and attached-file search"
                };
                if *offset > hits.len() {
                    return Err("invalid_search_offset: continuation is past the final hit".into());
                }
                let draft = largest_page(
                    &hits[*offset..],
                    max_tokens.saturating_mul(3),
                    |count, text, _| {
                        let next = offset + count;
                        let continuation = (next < hits.len()).then(|| {
                            submittable_request(
                                "search",
                                json!({"lane":lane,"query":query,"path_filter":path,"offset":next}),
                            )
                        });
                        let body = hits.get(*offset).and_then(|hit| {
                        let mut parts = hit.splitn(4, ':'); parts.next()?;
                        let file = parts.next()?; let line = parts.next()?.parse::<u32>().ok()?;
                        Some(submittable_request("read", json!({"path":file,"start_line":line,"end_line":line.saturating_add(60)})))
                    });
                        serialize(EvidenceUnitDraft {
                        payload:EvidencePayload::SearchTrace(SearchTraceEvidence { query:query.clone(),lane,hit_count:count as u32,kept_ids:vec![],
                            lane_status:format!("{backend} at {sha}; hits {}-{} of {} (locations, not complete bodies)\n{}", offset,next,hits.len(),text) }),
                        source:EvidenceSource {tool:"git_grep".into(),args:with_include_provenance(json!({"ref":sha,"lane":lane,"query":query,"path_filter":path,"offset":offset,
                            "totalHits":hits.len(),"omittedHits":hits.len()-next,"effectiveUnitByteLimit":max_tokens.saturating_mul(3),"continuation":continuation,"bodyContinuation":body}), &include_digests)},
                        gathered_at_git_head:sha.clone(),supersedes:vec![],
                    }, &sha)
                    },
                )?;
                return Ok(vec![draft]);
            }
            ResolvedRequestKind::Git {
                fact,
                git_ref,
                path,
                hunks,
            } if fact == "diff" => {
                let (base, tip) = range_commits(repository, &sha, git_ref, named_evidence)?;
                let path = path
                    .as_deref()
                    .map(|path| relative_path(repository, path))
                    .transpose()?;
                let mut command = vec![
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-color",
                    &base,
                    &tip,
                    "--",
                ];
                if let Some(path) = &path {
                    if !path.is_empty() {
                        command.push(path);
                    }
                }
                let text = git(repository, &command, false)?;
                return Ok(vec![diff_page(
                    &text,
                    &sha,
                    json!({"ref": sha, "range": git_ref, "base": base, "tip": tip, "path": path}),
                    hunks.as_ref(),
                    max_tokens.saturating_mul(3),
                )?]);
            }
            ResolvedRequestKind::Symbol {
                operation: EvidenceRequestType::FollowSymbol,
                symbol,
                path,
            } => {
                let text = text_symbol_lookup(repository, &sha, symbol, path, &includes)?;
                (
                    EvidencePayload::SearchTrace(SearchTraceEvidence {
                        query: symbol.clone(),
                        lane: SearchLane::Lexical,
                        hit_count: text
                            .lines()
                            .filter(|line| line.starts_with(&format!("{sha}:")))
                            .count() as u32,
                        kept_ids: vec![],
                        lane_status: text,
                    }),
                    "git_grep_symbol",
                    with_include_provenance(
                        json!({"ref": sha, "symbol": symbol, "path": relative_path(repository, path)?, "textBased": true}),
                        &include_digests,
                    ),
                )
            }
            ResolvedRequestKind::Symbol {
                operation: EvidenceRequestType::Outline,
                path,
                ..
            } => {
                let path = relative_path(repository, path)?;
                let object = if path.is_empty() {
                    sha.clone()
                } else {
                    format!("{sha}:{path}")
                };
                if git(repository, &["cat-file", "-t", &object], false)?.trim() != "tree" {
                    return Err(format!("unsupported_pinned_file_outline: {path}; supported alternative: read with address {{path, start_line:1, end_line:200}} or follow_symbol with address {{path,symbol}}"));
                }
                let text = git(
                    repository,
                    &["ls-tree", "-r", "--name-only", &object],
                    false,
                )?;
                (
                    EvidencePayload::GitFact(GitFactEvidence {
                        fact: GitFactKind::Commit,
                        ref_: sha.clone(),
                        path: Some(path.clone()),
                        line_range: None,
                        text: format!("Directory listing at {sha}:{path}\n{text}"),
                    }),
                    "git_ls_tree",
                    json!({"path": path, "ref": sha}),
                )
            }
            _ => return Err(unsupported(kind)),
        };
        let unit = EvidenceUnitDraft {
            payload,
            source: EvidenceSource {
                tool: tool.into(),
                args,
            },
            gathered_at_git_head: sha.clone(),
            supersedes: vec![],
        };
        let draft = serialize(unit, &sha)?;
        if draft.unit_json.len() > max_tokens.saturating_mul(3) {
            return Err(format!("page_exceeds_budget: result exceeds {} serialized bytes; supported alternative: a lexical search with a path_filter, or a read line interval", max_tokens.saturating_mul(3)));
        }
        Ok(vec![draft])
    })();
    result.map_err(|error| format!("pinned_follow_up_refused at {revision}: {error}"))
}
