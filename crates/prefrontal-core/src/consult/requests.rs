use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use super::types::{
    ArbitrationResult, EvidenceRequestType, LowerRequestInput, LoweringContext, LoweringResult,
    MemberBudgetAccounting, RequestCarry, RequestContribution, RequestPriority, RequestRejection,
    RequestRejectionCode, RequestResolution, ResolvedRequest, ResolvedRequestKind, RoundDecision,
    VerdictStatus,
};
use super::ConsultClass;

pub const MAX_REQUESTS_PER_MEMBER: usize = 8;

/// Absolute runaway guard for read requests. The actual snippet size is bounded
/// by the token budget in the module-owned resolver; this only limits one
/// request's line span when lowering a merge plan.
pub const MAX_READ_HARD_LINE_CEILING: u32 = 2_000;
pub const MAX_CARRIES: u8 = 2;

pub fn lower_requests(inputs: &[LowerRequestInput], context: &LoweringContext) -> LoweringResult {
    let repository_root = normalize_path(Path::new(&context.repository_root));
    let resolved_scope = resolve_path(&repository_root, Path::new(&context.resolved_scope));
    let mut requests = Vec::new();
    let mut rejections = Vec::new();

    for input in inputs {
        match lower_one(input, &repository_root, &resolved_scope) {
            Ok(request) => requests.push(request),
            Err((code, note)) => rejections.push(RequestRejection {
                member_id: input.member_id.clone(),
                ordinal: input.ordinal,
                code,
                digest_note: note,
            }),
        }
    }

    LoweringResult {
        requests: deduplicate_requests(enforce_member_ceiling(requests)),
        rejections,
    }
}

fn lower_one(
    input: &LowerRequestInput,
    repository_root: &Path,
    resolved_scope: &Path,
) -> Result<ResolvedRequest, (RequestRejectionCode, String)> {
    if let Some(scope) = input.request.scope.as_deref().filter(|scope| {
        !scope.contains(char::is_whitespace) && !matches!(*scope, "lexical" | "regex" | "semantic")
    }) {
        let scope = resolve_path(repository_root, Path::new(scope));
        if !scope.starts_with(repository_root) {
            return Err((
                RequestRejectionCode::OutsideRepository,
                format!(
                    "request {} scope canonicalized outside the repository: {}",
                    input.ordinal,
                    scope.display()
                ),
            ));
        }
        if !scope.starts_with(resolved_scope) {
            return Err((
                RequestRejectionCode::OutsideScope,
                format!(
                    "request {} scope canonicalized outside the consult scope: {}",
                    input.ordinal,
                    scope.display()
                ),
            ));
        }
    }

    let contribution = RequestContribution {
        member_id: input.member_id.clone(),
        ordinal: input.ordinal,
        priority: input.request.priority,
        expected_discriminant: input.request.expected_discriminant.clone(),
        max_tokens: input.request.max_tokens,
    };

    let kind = match (&input.request.request_type, &input.resolution) {
        (
            EvidenceRequestType::Read | EvidenceRequestType::ExpandAround,
            RequestResolution::Interval {
                path,
                start_line,
                end_line,
            },
        ) => {
            if *start_line == 0 || start_line > end_line {
                return Err((
                    RequestRejectionCode::InvalidInterval,
                    format!("request {} has an invalid line interval", input.ordinal),
                ));
            }
            let path = checked_path(path, repository_root, resolved_scope, input)?;
            ResolvedRequestKind::Read {
                path,
                start_line: *start_line,
                end_line: (*end_line)
                    .min(start_line.saturating_add(MAX_READ_HARD_LINE_CEILING.saturating_sub(1))),
            }
        }
        (
            operation @ (EvidenceRequestType::Zoom
            | EvidenceRequestType::Outline
            | EvidenceRequestType::FollowSymbol),
            RequestResolution::Symbol {
                symbol,
                candidate_paths,
            },
        ) => {
            if candidate_paths.is_empty() {
                return Err((
                    RequestRejectionCode::UnresolvableSymbol,
                    format!(
                        "unresolvable_symbol: request {} could not resolve symbol {symbol:?}; no path was guessed. Use follow_symbol with address {{path,symbol}}, or search with address {{lane:lexical,query,path_filter}}",
                        input.ordinal
                    ),
                ));
            }
            let mut paths = candidate_paths
                .iter()
                .map(|path| checked_path(path, repository_root, resolved_scope, input))
                .collect::<Result<Vec<_>, _>>()?;
            paths.sort();
            paths.dedup();
            if paths.len() == 1 {
                ResolvedRequestKind::Symbol {
                    operation: *operation,
                    symbol: symbol.clone(),
                    path: paths.remove(0),
                }
            } else {
                ResolvedRequestKind::NeedsSearchResolution {
                    operation: *operation,
                    symbol: symbol.clone(),
                    candidate_paths: paths,
                }
            }
        }
        (EvidenceRequestType::Callgraph, RequestResolution::Callgraph { op, symbol, depth }) => {
            let symbol = if let Some((path, symbol_name)) = symbol.split_once('#') {
                format!(
                    "{}#{symbol_name}",
                    checked_path(path, repository_root, resolved_scope, input)?
                )
            } else {
                symbol.trim().to_string()
            };
            ResolvedRequestKind::Callgraph {
                op: normalize_atom(op),
                symbol,
                depth: *depth,
            }
        }
        (
            EvidenceRequestType::Git,
            RequestResolution::Git {
                fact,
                git_ref,
                path,
                hunks,
            },
        ) => ResolvedRequestKind::Git {
            fact: normalize_atom(fact),
            git_ref: git_ref.trim().to_string(),
            path: path
                .as_deref()
                .map(|path| checked_path(path, repository_root, resolved_scope, input))
                .transpose()?,
            hunks: hunks.clone(),
        },
        (
            EvidenceRequestType::Search,
            RequestResolution::Search {
                lane,
                query,
                path_filter,
                offset,
            },
        ) => ResolvedRequestKind::Search {
            lane: normalize_atom(lane),
            query: normalize_query(query),
            path_filter: path_filter
                .as_deref()
                .map(|path| checked_path(path, repository_root, resolved_scope, input))
                .transpose()?,
            offset: *offset,
        },
        _ => {
            return Err((
                RequestRejectionCode::InvalidResolution,
                format!(
                    "request {} target does not match its {:?} operation",
                    input.ordinal, input.request.request_type
                ),
            ));
        }
    };

    Ok(ResolvedRequest {
        key: request_key(&kind),
        kind,
        contributions: vec![contribution],
    })
}

fn checked_path(
    raw: &str,
    repository_root: &Path,
    resolved_scope: &Path,
    input: &LowerRequestInput,
) -> Result<String, (RequestRejectionCode, String)> {
    // Lexical normalization is deliberate: this fold must be deterministic and cannot consult the
    // filesystem. The driver separately resolves symlinks before supplying repository paths.
    let canonical = resolve_path(repository_root, Path::new(raw));
    if !canonical.starts_with(repository_root) {
        return Err((
            RequestRejectionCode::OutsideRepository,
            format!(
                "request {} canonicalized outside the repository: {}",
                input.ordinal,
                canonical.display()
            ),
        ));
    }

    let request_scope = (!matches!(
        input.request.request_type,
        EvidenceRequestType::FollowSymbol
            | EvidenceRequestType::Zoom
            | EvidenceRequestType::Outline
            | EvidenceRequestType::Callgraph
    ))
    .then_some(input.request.scope.as_deref())
    .flatten()
    .map(|scope| resolve_path(repository_root, Path::new(scope)));
    let effective_scope = request_scope.as_deref().unwrap_or(resolved_scope);
    if !effective_scope.starts_with(resolved_scope) || !canonical.starts_with(effective_scope) {
        return Err((
            RequestRejectionCode::OutsideScope,
            format!(
                "request {} canonicalized outside the consult scope: {}",
                input.ordinal,
                canonical.display()
            ),
        ));
    }

    Ok(canonical.to_string_lossy().into_owned())
}

fn resolve_path(root: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        normalize_path(path)
    } else {
        normalize_path(&root.join(path))
    }
}

/// Repoint a request resolved in the caller repository at the equivalent path in the
/// pinned gather tree. Absolute paths outside the caller repository remain escapes.
pub fn rebase_request_path_for_gather(
    requested_path: &str,
    caller_directory: &Path,
    gather_root: &Path,
) -> Result<String, String> {
    let normalized_caller = normalize_path(caller_directory);
    let normalized_root = normalize_path(gather_root);
    let requested = Path::new(requested_path);
    let rebased = if requested.is_absolute() {
        let normalized_request = normalize_path(requested);
        let relative = normalized_request
            .strip_prefix(&normalized_caller)
            .map_err(|_| format!("snippet path {requested_path} escapes the gather root"))?;
        normalize_path(&normalized_root.join(relative))
    } else {
        normalize_path(&normalized_root.join(requested))
    };

    if !rebased.starts_with(&normalized_root) {
        return Err(format!(
            "snippet path {requested_path} escapes the gather root"
        ));
    }
    Ok(rebased.to_string_lossy().into_owned())
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut prefix = None;
    let mut rooted = false;
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::Prefix(value) => prefix = Some(value.as_os_str().to_owned()),
            Component::RootDir => {
                rooted = true;
                parts.clear();
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.last().is_some_and(|part| part != "..") {
                    parts.pop();
                } else if !rooted {
                    parts.push("..".into());
                }
            }
            Component::Normal(value) => parts.push(value.to_owned()),
        }
    }

    let mut normalized = PathBuf::new();
    if let Some(prefix) = prefix {
        normalized.push(prefix);
    }
    if rooted {
        normalized.push(std::path::MAIN_SEPARATOR_STR);
    }
    for part in parts {
        normalized.push(part);
    }
    normalized
}

fn normalize_atom(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

fn normalize_query(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn request_key(kind: &ResolvedRequestKind) -> String {
    match kind {
        ResolvedRequestKind::Read {
            path,
            start_line,
            end_line,
        } => format!("read:{path}:{start_line}-{end_line}"),
        ResolvedRequestKind::Symbol {
            operation,
            symbol,
            path,
        } => format!("{}:{path}:{symbol}", operation_token(*operation)),
        ResolvedRequestKind::NeedsSearchResolution {
            operation,
            symbol,
            candidate_paths,
        } => format!(
            "resolve:{}:{symbol}:{}",
            operation_token(*operation),
            candidate_paths.join("|")
        ),
        ResolvedRequestKind::Callgraph { op, symbol, depth } => {
            format!("callgraph:{op}:{symbol}:{depth}")
        }
        ResolvedRequestKind::Git {
            fact,
            git_ref,
            path,
            hunks,
        } => {
            let base = format!(
                "git:{fact}:{git_ref}:{}",
                path.as_deref().unwrap_or_default()
            );
            match hunks {
                Some(page) => format!("{base}:hunks:{}-{}:{}", page.from, page.to, page.offset),
                None => base,
            }
        }
        ResolvedRequestKind::Search {
            lane,
            query,
            path_filter,
            offset,
        } => {
            let base = format!("search:{lane}:{query}");
            if path_filter.is_none() && *offset == 0 {
                base
            } else {
                format!("{base}:{}:{offset}", path_filter.as_deref().unwrap_or(""))
            }
        }
    }
}

fn operation_token(operation: EvidenceRequestType) -> &'static str {
    match operation {
        EvidenceRequestType::Read => "read",
        EvidenceRequestType::ExpandAround => "expand_around",
        EvidenceRequestType::FollowSymbol => "follow_symbol",
        EvidenceRequestType::Zoom => "zoom",
        EvidenceRequestType::Outline => "outline",
        EvidenceRequestType::Callgraph => "callgraph",
        EvidenceRequestType::Git => "git",
        EvidenceRequestType::Search => "search",
    }
}

fn deduplicate_requests(mut requests: Vec<ResolvedRequest>) -> Vec<ResolvedRequest> {
    let mut ordinary = BTreeMap::<String, ResolvedRequest>::new();
    let mut intervals = BTreeMap::<String, Vec<ResolvedRequest>>::new();

    for request in requests.drain(..) {
        if let ResolvedRequestKind::Read { path, .. } = &request.kind {
            intervals.entry(path.clone()).or_default().push(request);
        } else if let Some(existing) = ordinary.get_mut(&request.key) {
            merge_contributions(&mut existing.contributions, request.contributions);
        } else {
            ordinary.insert(request.key.clone(), request);
        }
    }

    let mut output = ordinary.into_values().collect::<Vec<_>>();
    for (path, mut path_requests) in intervals {
        path_requests.sort_by_key(|request| match request.kind {
            ResolvedRequestKind::Read {
                start_line,
                end_line,
                ..
            } => (start_line, end_line),
            _ => unreachable!(),
        });
        let mut unions: Vec<(u32, u32, Vec<(u32, u32, Vec<RequestContribution>)>)> = Vec::new();
        for request in path_requests {
            let ResolvedRequestKind::Read {
                start_line,
                end_line,
                ..
            } = request.kind
            else {
                unreachable!()
            };
            if let Some((_, last_end, segments)) = unions.last_mut() {
                if start_line <= last_end.saturating_add(1) {
                    *last_end = (*last_end).max(end_line);
                    segments.push((start_line, end_line, request.contributions));
                    continue;
                }
            }
            unions.push((
                start_line,
                end_line,
                vec![(start_line, end_line, request.contributions)],
            ));
        }
        for (start_line, end_line, segments) in unions {
            let mut chunk_start = start_line;
            while chunk_start <= end_line {
                let chunk_end = end_line
                    .min(chunk_start.saturating_add(MAX_READ_HARD_LINE_CEILING.saturating_sub(1)));
                let mut contributions = Vec::new();
                for (segment_start, segment_end, segment_contributions) in &segments {
                    if *segment_start <= chunk_end && *segment_end >= chunk_start {
                        merge_contributions(&mut contributions, segment_contributions.clone());
                    }
                }
                output.push(ResolvedRequest {
                    key: format!("read:{path}:{chunk_start}-{chunk_end}"),
                    kind: ResolvedRequestKind::Read {
                        path: path.clone(),
                        start_line: chunk_start,
                        end_line: chunk_end,
                    },
                    contributions,
                });
                if chunk_end == u32::MAX {
                    break;
                }
                chunk_start = chunk_end + 1;
            }
        }
    }
    output.sort_by(|left, right| left.key.cmp(&right.key));
    output
}

fn merge_contributions(
    existing: &mut Vec<RequestContribution>,
    incoming: Vec<RequestContribution>,
) {
    for contribution in incoming {
        if !existing.iter().any(|candidate| {
            candidate.member_id == contribution.member_id
                && candidate.ordinal == contribution.ordinal
        }) {
            existing.push(contribution);
        }
    }
    existing.sort_by(|left, right| {
        (&left.member_id, left.ordinal).cmp(&(&right.member_id, right.ordinal))
    });
}

pub fn arbitrate_requests(
    current: &[ResolvedRequest],
    incoming_carries: &[RequestCarry],
    round_budget: usize,
) -> ArbitrationResult {
    arbitrate_requests_at(current, incoming_carries, round_budget, false)
}

pub fn arbitrate_requests_at(
    current: &[ResolvedRequest],
    incoming_carries: &[RequestCarry],
    round_budget: usize,
    pinned: bool,
) -> ArbitrationResult {
    let (candidates, carry_counts) = combine_candidates(current, incoming_carries);
    let candidates = enforce_member_ceiling(candidates);
    let members = candidates
        .iter()
        .flat_map(|request| {
            request
                .contributions
                .iter()
                .map(|item| item.member_id.clone())
        })
        .collect::<BTreeSet<_>>();
    let fair_share = if members.is_empty() {
        0
    } else {
        round_budget / members.len()
    };

    let mut granted = Vec::new();
    let mut granted_keys = BTreeSet::new();
    let mut member_grants = BTreeMap::<String, BTreeSet<String>>::new();
    let mut interpretive_used = BTreeSet::<String>::new();

    // Reserving complete member shares before global ranking prevents a large request list from
    // consuming capacity that belongs to a member with only one request.
    for member in &members {
        while member_grants.get(member).map_or(0, BTreeSet::len) < fair_share
            && granted.len() < round_budget
        {
            let Some(index) = best_candidate(
                &candidates,
                &granted_keys,
                &interpretive_used,
                Some(member),
                pinned,
            ) else {
                break;
            };
            grant(
                &candidates[index],
                &mut granted,
                &mut granted_keys,
                &mut member_grants,
                &mut interpretive_used,
                pinned,
            );
        }
    }

    while granted.len() < round_budget {
        let Some(index) =
            best_candidate(&candidates, &granted_keys, &interpretive_used, None, pinned)
        else {
            break;
        };
        grant(
            &candidates[index],
            &mut granted,
            &mut granted_keys,
            &mut member_grants,
            &mut interpretive_used,
            pinned,
        );
    }

    let mut carries = Vec::new();
    let mut dropped_after_two_carries = Vec::new();
    for request in candidates
        .iter()
        .filter(|request| !granted_keys.contains(&request.key))
    {
        let prior_count = carry_counts.get(&request.key).copied().unwrap_or(0);
        if prior_count >= MAX_CARRIES {
            dropped_after_two_carries.push(request.clone());
        } else {
            let mut carried = request.clone();
            for contribution in &mut carried.contributions {
                if !pinned || contribution.priority != RequestPriority::Blocking {
                    contribution.priority = contribution.priority.decay();
                }
            }
            carries.push(RequestCarry {
                request: carried,
                carry_count: prior_count + 1,
            });
        }
    }

    let member_accounting = members
        .into_iter()
        .map(|member_id| {
            let granted_for_member = member_grants.remove(&member_id).unwrap_or_default();
            let starved_keys = candidates
                .iter()
                .filter(|request| {
                    request
                        .contributions
                        .iter()
                        .any(|item| item.member_id == member_id)
                        && !granted_keys.contains(&request.key)
                })
                .map(|request| request.key.clone())
                .collect::<Vec<_>>();
            let carried_keys = carries
                .iter()
                .filter(|carry| {
                    carry
                        .request
                        .contributions
                        .iter()
                        .any(|item| item.member_id == member_id)
                })
                .map(|carry| carry.request.key.clone())
                .collect();
            MemberBudgetAccounting {
                member_id,
                fair_share,
                granted_keys: granted_for_member.into_iter().collect(),
                starved_keys,
                carried_keys,
            }
        })
        .collect();

    ArbitrationResult {
        granted,
        carries,
        dropped_after_two_carries,
        members: member_accounting,
    }
}

fn combine_candidates(
    current: &[ResolvedRequest],
    carries: &[RequestCarry],
) -> (Vec<ResolvedRequest>, BTreeMap<String, u8>) {
    let mut carry_ages = BTreeMap::new();
    for carry in carries {
        for contribution in &carry.request.contributions {
            carry_ages
                .entry((contribution.member_id.clone(), contribution.ordinal))
                .and_modify(|age: &mut u8| *age = (*age).max(carry.carry_count))
                .or_insert(carry.carry_count);
        }
    }
    let candidates = deduplicate_requests(
        carries
            .iter()
            .map(|carry| carry.request.clone())
            .chain(current.iter().cloned())
            .collect(),
    );
    let carry_counts = candidates
        .iter()
        .filter_map(|request| {
            request
                .contributions
                .iter()
                .filter_map(|contribution| {
                    carry_ages
                        .get(&(contribution.member_id.clone(), contribution.ordinal))
                        .copied()
                })
                .max()
                .map(|age| (request.key.clone(), age))
        })
        .collect();
    (candidates, carry_counts)
}

fn enforce_member_ceiling(mut requests: Vec<ResolvedRequest>) -> Vec<ResolvedRequest> {
    let mut ranked = requests
        .iter()
        .flat_map(|request| {
            request.contributions.iter().map(|contribution| {
                (
                    contribution.member_id.clone(),
                    contribution.priority,
                    contribution.ordinal,
                    request.key.clone(),
                )
            })
        })
        .collect::<Vec<_>>();
    ranked.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| right.1.cmp(&left.1))
            .then_with(|| left.2.cmp(&right.2))
            .then_with(|| left.3.cmp(&right.3))
    });

    let mut counts = BTreeMap::<String, usize>::new();
    let mut admitted = BTreeSet::new();
    for (member_id, _, ordinal, request_key) in ranked {
        let count = counts.entry(member_id.clone()).or_default();
        if *count < MAX_REQUESTS_PER_MEMBER {
            *count += 1;
            admitted.insert((request_key, member_id, ordinal));
        }
    }
    for request in &mut requests {
        request.contributions.retain(|contribution| {
            admitted.contains(&(
                request.key.clone(),
                contribution.member_id.clone(),
                contribution.ordinal,
            ))
        });
    }
    requests.retain(|request| !request.contributions.is_empty());
    requests
}

fn best_candidate(
    candidates: &[ResolvedRequest],
    granted: &BTreeSet<String>,
    interpretive_used: &BTreeSet<String>,
    reserved_for: Option<&str>,
    pinned: bool,
) -> Option<usize> {
    candidates
        .iter()
        .enumerate()
        .filter(|(_, request)| !granted.contains(&request.key))
        .filter(|(_, request)| {
            reserved_for.is_none_or(|member| {
                request
                    .contributions
                    .iter()
                    .any(|item| item.member_id == member)
            })
        })
        .filter(|(_, request)| interpretive_allowed(request, interpretive_used, pinned))
        .max_by(|(_, left), (_, right)| compare_rank(left, right, candidates, granted, pinned))
        .map(|(index, _)| index)
}

fn interpretive_allowed(request: &ResolvedRequest, used: &BTreeSet<String>, pinned: bool) -> bool {
    !request.kind.is_interpretive_at(pinned)
        || request
            .contributions
            .iter()
            .all(|item| !used.contains(&item.member_id))
}

fn compare_rank(
    left: &ResolvedRequest,
    right: &ResolvedRequest,
    candidates: &[ResolvedRequest],
    granted: &BTreeSet<String>,
    pinned: bool,
) -> std::cmp::Ordering {
    let left_members = unique_member_count(left);
    let right_members = unique_member_count(right);
    left_members
        .cmp(&right_members)
        .then_with(|| {
            if pinned {
                max_priority(left).cmp(&max_priority(right))
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .then_with(|| {
            marginal_interval_coverage(left, candidates, granted)
                .cmp(&marginal_interval_coverage(right, candidates, granted))
        })
        .then_with(|| max_priority(left).cmp(&max_priority(right)))
        .then_with(|| discriminant_hint(left).cmp(&discriminant_hint(right)))
        .then_with(|| right.key.cmp(&left.key))
}

fn unique_member_count(request: &ResolvedRequest) -> usize {
    request
        .contributions
        .iter()
        .map(|item| &item.member_id)
        .collect::<BTreeSet<_>>()
        .len()
}

fn marginal_interval_coverage(
    request: &ResolvedRequest,
    candidates: &[ResolvedRequest],
    granted: &BTreeSet<String>,
) -> u64 {
    let ResolvedRequestKind::Read {
        path,
        start_line,
        end_line,
    } = &request.kind
    else {
        return 0;
    };
    let mut uncovered = (*end_line as u64).saturating_sub(*start_line as u64) + 1;
    for other in candidates
        .iter()
        .filter(|other| granted.contains(&other.key))
    {
        let ResolvedRequestKind::Read {
            path: other_path,
            start_line: other_start,
            end_line: other_end,
        } = &other.kind
        else {
            continue;
        };
        if path == other_path {
            let overlap_start = (*start_line).max(*other_start);
            let overlap_end = (*end_line).min(*other_end);
            if overlap_start <= overlap_end {
                uncovered = uncovered.saturating_sub((overlap_end - overlap_start + 1) as u64);
            }
        }
    }
    uncovered
}

fn max_priority(request: &ResolvedRequest) -> RequestPriority {
    request
        .contributions
        .iter()
        .map(|item| item.priority)
        .max()
        .unwrap_or(RequestPriority::Curiosity)
}

fn discriminant_hint(request: &ResolvedRequest) -> bool {
    request
        .contributions
        .iter()
        .any(|item| item.expected_discriminant.is_some())
}

fn grant(
    request: &ResolvedRequest,
    granted: &mut Vec<ResolvedRequest>,
    granted_keys: &mut BTreeSet<String>,
    member_grants: &mut BTreeMap<String, BTreeSet<String>>,
    interpretive_used: &mut BTreeSet<String>,
    pinned: bool,
) {
    if !granted_keys.insert(request.key.clone()) {
        return;
    }
    for contribution in &request.contributions {
        member_grants
            .entry(contribution.member_id.clone())
            .or_default()
            .insert(request.key.clone());
        if request.kind.is_interpretive_at(pinned) {
            interpretive_used.insert(contribution.member_id.clone());
        }
    }
    granted.push(request.clone());
}

pub fn decide_round(
    class: ConsultClass,
    round: u32,
    verdict_statuses: &[VerdictStatus],
) -> RoundDecision {
    if !verdict_statuses.contains(&VerdictStatus::NeedMoreContext) {
        return RoundDecision::Synthesize;
    }
    if round < class.round_cap() {
        RoundDecision::EnterMerge
    } else if round == class.round_cap() {
        RoundDecision::UnionRegatherThenForcedFinal
    } else {
        RoundDecision::RefuseFurtherMerge
    }
}

pub fn stamp_forced_final(status: &mut VerdictStatus) {
    *status = VerdictStatus::ForcedFinal;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consult::{EvidenceRequest, LoweringContext, RequestResolution};

    fn request(
        member: &str,
        ordinal: u32,
        request_type: EvidenceRequestType,
        priority: RequestPriority,
        resolution: RequestResolution,
    ) -> LowerRequestInput {
        LowerRequestInput {
            member_id: member.into(),
            ordinal,
            request: EvidenceRequest {
                address: None,
                request_type,
                target: "wire target".into(),
                scope: None,
                priority,
                expected_discriminant: None,
                max_tokens: None,
            },
            resolution,
        }
    }

    fn absolute_fixture_path(name: &str) -> PathBuf {
        let root = Path::new(if cfg!(windows) { r"C:\" } else { "/" });
        name.split('/')
            .fold(root.to_path_buf(), |path, part| path.join(part))
    }

    fn context() -> LoweringContext {
        LoweringContext {
            repository_root: absolute_fixture_path("repo").to_string_lossy().into_owned(),
            resolved_scope: absolute_fixture_path("repo/src")
                .to_string_lossy()
                .into_owned(),
        }
    }

    fn search(member: &str, ordinal: u32, priority: RequestPriority) -> ResolvedRequest {
        let input = request(
            member,
            ordinal,
            EvidenceRequestType::Search,
            priority,
            RequestResolution::Search {
                path_filter: None,
                offset: 0,
                lane: "semantic".into(),
                query: format!("query {ordinal}"),
            },
        );
        lower_requests(&[input], &context()).requests.remove(0)
    }

    fn deterministic(member: &str, ordinal: u32, priority: RequestPriority) -> ResolvedRequest {
        let input = request(
            member,
            ordinal,
            EvidenceRequestType::Callgraph,
            priority,
            RequestResolution::Callgraph {
                op: "callers".into(),
                symbol: format!("symbol-{member}-{ordinal}"),
                depth: 1,
            },
        );
        lower_requests(&[input], &context()).requests.remove(0)
    }

    #[test]
    fn request_schema_uses_type_and_optional_hint_fields() {
        let value = serde_json::to_value(EvidenceRequest {
            address: None,
            request_type: EvidenceRequestType::Read,
            target: "src/lib.rs:1-2".into(),
            scope: None,
            priority: RequestPriority::Blocking,
            expected_discriminant: None,
            max_tokens: None,
        })
        .unwrap();
        assert_eq!(value["type"], "read");
        assert_eq!(value["priority"], "blocking");
        assert!(value.get("scope").is_none());
    }

    #[test]
    fn interval_union_merges_overlaps_and_adjacency_regardless_of_input_order() {
        for permutation in [
            vec![(5, 8), (1, 3), (4, 4), (12, 15)],
            vec![(12, 15), (4, 4), (1, 3), (5, 8)],
            vec![(4, 4), (12, 15), (5, 8), (1, 3)],
        ] {
            let inputs = permutation
                .into_iter()
                .enumerate()
                .map(|(ordinal, (start_line, end_line))| {
                    request(
                        "member-a",
                        ordinal as u32,
                        EvidenceRequestType::Read,
                        RequestPriority::Useful,
                        RequestResolution::Interval {
                            path: "src/lib.rs".into(),
                            start_line,
                            end_line,
                        },
                    )
                })
                .collect::<Vec<_>>();
            let lowered = lower_requests(&inputs, &context());
            let intervals = lowered
                .requests
                .iter()
                .map(|request| match request.kind {
                    ResolvedRequestKind::Read {
                        start_line,
                        end_line,
                        ..
                    } => (start_line, end_line),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            assert_eq!(intervals, vec![(1, 8), (12, 15)]);
        }
    }

    #[test]
    fn member_ceiling_applies_before_adjacent_intervals_are_unioned() {
        let inputs = (0..12)
            .map(|ordinal| {
                request(
                    "member-a",
                    ordinal,
                    EvidenceRequestType::Read,
                    RequestPriority::Useful,
                    RequestResolution::Interval {
                        path: "src/lib.rs".into(),
                        start_line: ordinal + 1,
                        end_line: ordinal + 1,
                    },
                )
            })
            .collect::<Vec<_>>();
        let lowered = lower_requests(&inputs, &context());
        assert_eq!(lowered.requests.len(), 1);
        assert_eq!(
            lowered.requests[0].contributions.len(),
            MAX_REQUESTS_PER_MEMBER
        );
        assert_eq!(
            lowered.requests[0].kind,
            ResolvedRequestKind::Read {
                path: absolute_fixture_path("repo/src/lib.rs")
                    .to_string_lossy()
                    .into_owned(),
                start_line: 1,
                end_line: MAX_REQUESTS_PER_MEMBER as u32,
            }
        );
    }

    #[test]
    fn read_intervals_are_split_to_the_hard_line_ceiling() {
        let lowered = lower_requests(
            &[request(
                "member-a",
                0,
                EvidenceRequestType::Read,
                RequestPriority::Useful,
                RequestResolution::Interval {
                    path: "src/lib.rs".into(),
                    start_line: 1,
                    end_line: 10_000,
                },
            )],
            &context(),
        );
        assert_eq!(lowered.requests.len(), 1);
        assert_eq!(
            lowered.requests[0].kind,
            ResolvedRequestKind::Read {
                path: absolute_fixture_path("repo/src/lib.rs")
                    .to_string_lossy()
                    .into_owned(),
                start_line: 1,
                end_line: MAX_READ_HARD_LINE_CEILING,
            }
        );
    }

    #[test]
    fn overlapping_carry_and_current_intervals_reunion_at_max_carry_age() {
        let old = lower_requests(
            &[request(
                "member-a",
                0,
                EvidenceRequestType::Read,
                RequestPriority::Useful,
                RequestResolution::Interval {
                    path: "src/lib.rs".into(),
                    start_line: 10,
                    end_line: 20,
                },
            )],
            &context(),
        )
        .requests
        .remove(0);
        let current = lower_requests(
            &[request(
                "member-b",
                0,
                EvidenceRequestType::Read,
                RequestPriority::Useful,
                RequestResolution::Interval {
                    path: "src/lib.rs".into(),
                    start_line: 15,
                    end_line: 25,
                },
            )],
            &context(),
        )
        .requests;
        let (combined, carry_ages) = combine_candidates(
            &current,
            &[RequestCarry {
                request: old,
                carry_count: 2,
            }],
        );
        assert_eq!(combined.len(), 1);
        assert_eq!(
            combined[0].kind,
            ResolvedRequestKind::Read {
                path: absolute_fixture_path("repo/src/lib.rs")
                    .to_string_lossy()
                    .into_owned(),
                start_line: 10,
                end_line: 25,
            }
        );
        assert_eq!(carry_ages.get(&combined[0].key), Some(&2));
    }

    #[test]
    fn dedup_keys_are_specific_to_every_operation_family() {
        let inputs = vec![
            request(
                "a",
                0,
                EvidenceRequestType::Zoom,
                RequestPriority::Useful,
                RequestResolution::Symbol {
                    symbol: "Thing".into(),
                    candidate_paths: vec!["src/lib.rs".into()],
                },
            ),
            request(
                "b",
                0,
                EvidenceRequestType::Outline,
                RequestPriority::Useful,
                RequestResolution::Symbol {
                    symbol: "Thing".into(),
                    candidate_paths: vec!["src/lib.rs".into()],
                },
            ),
            request(
                "a",
                1,
                EvidenceRequestType::Callgraph,
                RequestPriority::Useful,
                RequestResolution::Callgraph {
                    op: "CALLERS".into(),
                    symbol: "Thing".into(),
                    depth: 2,
                },
            ),
            request(
                "a",
                2,
                EvidenceRequestType::Git,
                RequestPriority::Useful,
                RequestResolution::Git {
                    fact: "BLAME".into(),
                    git_ref: "HEAD".into(),
                    path: Some("src/lib.rs".into()),
                    hunks: None,
                },
            ),
            request(
                "a",
                3,
                EvidenceRequestType::Search,
                RequestPriority::Useful,
                RequestResolution::Search {
                    path_filter: None,
                    offset: 0,
                    lane: "SEMANTIC".into(),
                    query: "  how   Thing works ".into(),
                },
            ),
            request(
                "b",
                4,
                EvidenceRequestType::Search,
                RequestPriority::Blocking,
                RequestResolution::Search {
                    path_filter: None,
                    offset: 0,
                    lane: "semantic".into(),
                    query: "how Thing works".into(),
                },
            ),
        ];
        let result = lower_requests(&inputs, &context());
        assert_eq!(result.requests.len(), 5);
        let search = result
            .requests
            .iter()
            .find(|request| request.key == "search:semantic:how Thing works")
            .unwrap();
        assert_eq!(search.contributions.len(), 2);
    }

    #[test]
    fn read_and_expand_share_interval_keys_and_follow_symbol_deduplicates() {
        let inputs = vec![
            request(
                "a",
                0,
                EvidenceRequestType::Read,
                RequestPriority::Useful,
                RequestResolution::Interval {
                    path: "src/lib.rs".into(),
                    start_line: 1,
                    end_line: 2,
                },
            ),
            request(
                "b",
                0,
                EvidenceRequestType::ExpandAround,
                RequestPriority::Useful,
                RequestResolution::Interval {
                    path: "src/lib.rs".into(),
                    start_line: 3,
                    end_line: 4,
                },
            ),
            request(
                "a",
                1,
                EvidenceRequestType::FollowSymbol,
                RequestPriority::Useful,
                RequestResolution::Symbol {
                    symbol: "Thing".into(),
                    candidate_paths: vec!["src/lib.rs".into()],
                },
            ),
            request(
                "b",
                1,
                EvidenceRequestType::FollowSymbol,
                RequestPriority::Blocking,
                RequestResolution::Symbol {
                    symbol: "Thing".into(),
                    candidate_paths: vec!["src/lib.rs".into()],
                },
            ),
        ];
        let result = lower_requests(&inputs, &context());
        assert_eq!(result.requests.len(), 2);
        assert_eq!(result.requests[0].contributions.len(), 2);
        assert_eq!(result.requests[1].contributions.len(), 2);
    }

    #[test]
    fn ambiguous_symbols_need_search_and_unresolvable_symbols_are_rejected() {
        let ambiguous = request(
            "a",
            0,
            EvidenceRequestType::Zoom,
            RequestPriority::Useful,
            RequestResolution::Symbol {
                symbol: "Thing".into(),
                candidate_paths: vec!["src/a.rs".into(), "src/b.rs".into()],
            },
        );
        let missing = request(
            "b",
            0,
            EvidenceRequestType::Zoom,
            RequestPriority::Useful,
            RequestResolution::Symbol {
                symbol: "Missing".into(),
                candidate_paths: vec![],
            },
        );
        let result = lower_requests(&[ambiguous, missing], &context());
        assert!(matches!(
            result.requests[0].kind,
            ResolvedRequestKind::NeedsSearchResolution { .. }
        ));
        assert_eq!(
            result.rejections[0].code,
            RequestRejectionCode::UnresolvableSymbol
        );
    }

    #[test]
    fn mutation_proof_absolute_path_outside_caller_repository_stays_refused() {
        let error = rebase_request_path_for_gather(
            absolute_fixture_path("outside/other-repo/src/lib.rs")
                .to_str()
                .unwrap(),
            &absolute_fixture_path("caller/repo"),
            &absolute_fixture_path("pinned/worktree"),
        )
        .expect_err("an absolute path outside the caller repository must be refused");
        assert!(error.contains("escapes the gather root"), "{error}");
    }

    #[test]
    fn path_is_canonicalized_before_scope_validation() {
        let outside = request(
            "a",
            0,
            EvidenceRequestType::Read,
            RequestPriority::Useful,
            RequestResolution::Interval {
                path: "src/../Cargo.toml".into(),
                start_line: 1,
                end_line: 1,
            },
        );
        let result = lower_requests(&[outside], &context());
        assert!(result.requests.is_empty());
        assert_eq!(
            result.rejections[0].code,
            RequestRejectionCode::OutsideScope
        );
        assert!(result.rejections[0]
            .digest_note
            .contains(absolute_fixture_path("repo/Cargo.toml").to_str().unwrap()));

        let mut scoped_search = request(
            "b",
            0,
            EvidenceRequestType::Search,
            RequestPriority::Useful,
            RequestResolution::Search {
                path_filter: None,
                offset: 0,
                lane: "semantic".into(),
                query: "query".into(),
            },
        );
        scoped_search.request.scope = Some("src/../../outside".into());
        let result = lower_requests(&[scoped_search], &context());
        assert_eq!(
            result.rejections[0].code,
            RequestRejectionCode::OutsideRepository
        );
    }

    #[test]
    fn flooding_member_cannot_displace_quiet_members_fair_share() {
        for flood_size in 1..=24 {
            let mut requests = (0..flood_size)
                .map(|ordinal| deterministic("flood", ordinal, RequestPriority::Blocking))
                .collect::<Vec<_>>();
            requests.push(deterministic("quiet", 0, RequestPriority::Curiosity));
            let result = arbitrate_requests(&requests, &[], 2);
            assert!(result.granted.iter().any(|request| {
                request
                    .contributions
                    .iter()
                    .any(|item| item.member_id == "quiet")
            }));
        }
    }

    #[test]
    fn all_blocking_priority_adds_no_budget() {
        let low = (0..10)
            .map(|ordinal| deterministic("member", ordinal, RequestPriority::Curiosity))
            .collect::<Vec<_>>();
        let blocking = (0..10)
            .map(|ordinal| deterministic("member", ordinal, RequestPriority::Blocking))
            .collect::<Vec<_>>();
        assert_eq!(arbitrate_requests(&low, &[], 4).granted.len(), 4);
        assert_eq!(arbitrate_requests(&blocking, &[], 4).granted.len(), 4);
    }

    #[test]
    fn set_cover_prefers_the_largest_marginal_interval_after_member_count() {
        let contribution = |member: &str| RequestContribution {
            member_id: member.into(),
            ordinal: 0,
            priority: RequestPriority::Useful,
            expected_discriminant: None,
            max_tokens: None,
        };
        let interval = |key: &str, start_line, end_line, contributions| ResolvedRequest {
            key: key.into(),
            kind: ResolvedRequestKind::Read {
                path: "/repo/src/lib.rs".into(),
                start_line,
                end_line,
            },
            contributions,
        };
        let requests = vec![
            interval("shared", 1, 10, vec![contribution("a"), contribution("b")]),
            interval("overlap", 1, 20, vec![contribution("a")]),
            interval("disjoint", 30, 45, vec![contribution("b")]),
        ];
        let result = arbitrate_requests(&requests, &[], 2);
        assert_eq!(
            result
                .granted
                .iter()
                .map(|request| request.key.as_str())
                .collect::<Vec<_>>(),
            vec!["read:/repo/src/lib.rs:1-20", "read:/repo/src/lib.rs:30-45"]
        );
    }

    #[test]
    fn interpretive_dispatch_is_capped_at_one_per_member() {
        let requests = vec![
            search("a", 0, RequestPriority::Blocking),
            search("a", 1, RequestPriority::Blocking),
            search("b", 2, RequestPriority::Blocking),
        ];
        let result = arbitrate_requests(&requests, &[], 3);
        assert_eq!(result.granted.len(), 2);
        for member in ["a", "b"] {
            assert!(
                result
                    .granted
                    .iter()
                    .filter(|request| request
                        .contributions
                        .iter()
                        .any(|item| item.member_id == member))
                    .count()
                    <= 1
            );
        }
    }

    #[test]
    fn carry_priority_decays_and_drops_after_two_carries() {
        let pending = search("a", 0, RequestPriority::Blocking);
        let first = arbitrate_requests(&[pending], &[], 0);
        assert_eq!(first.carries[0].carry_count, 1);
        assert_eq!(
            first.carries[0].request.contributions[0].priority,
            RequestPriority::Useful
        );
        let second = arbitrate_requests(&[], &first.carries, 0);
        assert_eq!(second.carries[0].carry_count, 2);
        assert_eq!(
            second.carries[0].request.contributions[0].priority,
            RequestPriority::Curiosity
        );
        let third = arbitrate_requests(&[], &second.carries, 0);
        assert!(third.carries.is_empty());
        assert_eq!(third.dropped_after_two_carries.len(), 1);
    }

    #[test]
    fn reissued_request_keeps_its_carry_age() {
        let pending = search("a", 0, RequestPriority::Blocking);
        let first = arbitrate_requests(std::slice::from_ref(&pending), &[], 0);
        let second = arbitrate_requests(std::slice::from_ref(&pending), &first.carries, 0);
        assert_eq!(second.carries[0].carry_count, 2);
        let third = arbitrate_requests(&[pending], &second.carries, 0);
        assert!(third.carries.is_empty());
        assert_eq!(third.dropped_after_two_carries.len(), 1);
    }

    #[test]
    fn carry_state_round_trips_through_budget_json() {
        let first = arbitrate_requests(&[search("a", 0, RequestPriority::Blocking)], &[], 0);
        let encoded = serde_json::to_string(&first.carries).unwrap();
        let decoded: Vec<RequestCarry> = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, first.carries);
    }

    #[test]
    fn per_member_request_ceiling_is_eight() {
        let requests = (0..12)
            .map(|ordinal| {
                let mut request = search("member", ordinal, RequestPriority::Useful);
                request.kind = ResolvedRequestKind::Callgraph {
                    op: "callers".into(),
                    symbol: format!("symbol-{ordinal}"),
                    depth: 1,
                };
                request.key = format!("callgraph:callers:symbol-{ordinal}:1");
                request
            })
            .collect::<Vec<_>>();
        let result = arbitrate_requests(&requests, &[], 20);
        assert_eq!(result.granted.len(), MAX_REQUESTS_PER_MEMBER);
    }

    #[test]
    fn member_ceiling_keeps_priority_before_normalized_key_order() {
        let mut requests = Vec::new();
        for ordinal in 0..9 {
            let priority = if ordinal == 0 {
                RequestPriority::Curiosity
            } else {
                RequestPriority::Blocking
            };
            let mut request = deterministic("member", ordinal, priority);
            request.key = if ordinal == 0 {
                "aaa-curiosity".into()
            } else {
                format!("zzz-blocking-{ordinal}")
            };
            requests.push(request);
        }
        let result = arbitrate_requests(&requests, &[], 20);
        assert_eq!(result.granted.len(), MAX_REQUESTS_PER_MEMBER);
        assert!(result
            .granted
            .iter()
            .all(|request| request.key != "aaa-curiosity"));
    }

    #[test]
    fn round_caps_trigger_one_forced_final_round_and_then_refuse_merge() {
        for (class, cap) in [
            (ConsultClass::Audit, 3),
            (ConsultClass::Diagnose, 3),
            (ConsultClass::DesignReview, 3),
            (ConsultClass::Evaluate, 1),
            (ConsultClass::Explain, 1),
        ] {
            assert_eq!(class.round_cap(), cap);
        }
        assert_eq!(
            decide_round(ConsultClass::Evaluate, 0, &[VerdictStatus::NeedMoreContext]),
            RoundDecision::EnterMerge
        );
        assert_eq!(
            decide_round(ConsultClass::Evaluate, 1, &[VerdictStatus::NeedMoreContext]),
            RoundDecision::UnionRegatherThenForcedFinal
        );
        assert_eq!(
            decide_round(ConsultClass::Evaluate, 2, &[VerdictStatus::NeedMoreContext]),
            RoundDecision::RefuseFurtherMerge
        );
        assert_eq!(
            decide_round(
                ConsultClass::Audit,
                0,
                &[VerdictStatus::Final, VerdictStatus::Abstain]
            ),
            RoundDecision::Synthesize
        );
        let mut status = VerdictStatus::NeedMoreContext;
        stamp_forced_final(&mut status);
        assert_eq!(status, VerdictStatus::ForcedFinal);
    }
}
