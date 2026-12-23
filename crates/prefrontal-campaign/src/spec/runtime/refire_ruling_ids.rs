//! Record-local labels in a refire's ruling projection. The ledger stays verbatim.

use super::*;
use regex::Regex;
use std::borrow::Cow;
use std::sync::LazyLock;

const OWNER_LABEL: &str = "owner-ruling-";

/// A projected label precedes the original label and body, which remain readable
/// as written. Only the projected label is an application or withdrawal key.
pub(super) fn projected_ruling_label(text: &str) -> Option<(&str, &str)> {
    let line = text
        .trim_start()
        .trim_start_matches(['-', '*', '#'])
        .trim_start();
    let (id, original) = line.split_once(". ")?;
    (id.starts_with(OWNER_LABEL)
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
    .then_some((id, original))
}

pub(super) fn project_owner_labels(record: &SpecDecisionRecord, text: &str) -> String {
    let implicit = super::refire::leading_owner_ruling_markers(text);
    let mut implicit = implicit.into_iter().peekable();
    let mut fenced = None;
    let mut offset = 0;
    let mut occurrence = 0;
    let mut body = String::new();
    for line in text.split_inclusive('\n') {
        let number = implicit.next_if(|(at, _)| *at == offset).map(|(_, n)| n);
        offset += line.len();
        if ruling_fence_line(line, &mut fenced) {
            body.push_str(line);
            continue;
        }
        let id = number
            .map(|n| format!("R{n}"))
            .or_else(|| ruling_paragraph_id(line));
        if let Some(id) = id {
            occurrence += 1;
            let original = line
                .trim_start()
                .trim_start_matches(['-', '*', '#'])
                .trim_start();
            body.push_str(&line[..line.len() - original.len()]);
            body.push_str(&format!(
                "{OWNER_LABEL}{}-r{}-s{}-{occurrence}-{id}. ",
                record.campaign_id, record.round_index, record.seq,
            ));
            body.push_str(original);
        } else {
            body.push_str(line);
        }
    }
    body
}

/// Fence contents can themselves look like ruling labels or supersession prose.
pub(super) fn ruling_fence_line(line: &str, fence: &mut Option<(u8, usize)>) -> bool {
    let trimmed = line.trim_start().as_bytes();
    if let Some(&symbol @ (b'`' | b'~')) = trimmed.first() {
        let width = trimmed.iter().take_while(|&&b| b == symbol).count();
        match *fence {
            None if width >= 3 => {
                *fence = Some((symbol, width));
                return true;
            }
            Some((opening, minimum))
                if opening == symbol
                    && width >= minimum
                    && trimmed[width..].iter().all(u8::is_ascii_whitespace) =>
            {
                *fence = None;
                return true;
            }
            _ => {}
        }
    }
    fence.is_some()
}

pub(super) fn unproject_owner_labels(text: &str) -> Cow<'_, str> {
    if !text.contains(OWNER_LABEL) {
        return Cow::Borrowed(text);
    }
    let mut original_text = String::new();
    let mut fence = None;
    for line in text.split_inclusive('\n') {
        if let Some((id, original)) = (!ruling_fence_line(line, &mut fence))
            .then(|| projected_ruling_label(line))
            .flatten()
        {
            let prefix = line.len() - original.len() - id.len() - 2;
            original_text.push_str(&line[..prefix]);
            original_text.push_str(original);
        } else {
            original_text.push_str(line);
        }
    }
    Cow::Owned(original_text)
}

fn local_id(text: &str) -> Option<String> {
    if let Some((_, original)) = projected_ruling_label(text) {
        return ruling_paragraph_id(original)
            .or_else(|| {
                super::refire::markdown_ruling_number(original).map(|number| format!("R{number}"))
            })
            .or_else(|| ruling_paragraph_id(&format!("#### {original}")));
    }
    ruling_paragraph_id(text)
}

/// A bare id is an alias only when it names exactly one active ruling. A file
/// restating its own id still denotes one ruling, not two aliases.
pub(super) fn ruling_aliases<'a>(
    texts: impl IntoIterator<Item = &'a str>,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut aliases = BTreeMap::<_, BTreeSet<_>>::new();
    for text in texts {
        if let Some((id, alias)) = ruling_paragraph_id(text).zip(local_id(text)) {
            aliases.entry(alias).or_default().insert(id);
        }
    }
    aliases
}

pub(super) fn resolve_requested_withdrawals(
    inherited: &[SpecDecisionRecord],
    document: &SpecDocument,
    requested: Vec<String>,
) -> Result<BTreeSet<String>, ManagerOpError> {
    if requested.is_empty() {
        return Ok(BTreeSet::new());
    }
    let projected = spec_refire_rulings(None, inherited)?;
    let items = spec_ruling_items(projected.body.as_deref().unwrap_or(""));
    let legacy = legacy_supplied_rulings(document);
    let aliases = ruling_aliases(
        items
            .iter()
            .map(|item| item.text.as_str())
            .chain(legacy.iter().flat_map(|body| ruling_text_chunks(body))),
    );
    let mut resolved = BTreeSet::new();
    for id in requested {
        match aliases.get(&id) {
            Some(matches) if matches.len() == 1 => resolved.extend(matches.iter().cloned()),
            Some(_) => {}
            None if items.iter().any(|item| item.id == id) => {
                resolved.insert(id);
            }
            None => {
                return Err(ManagerOpError::spec_refire_rulings_invalid(format!(
                    "cannot withdraw unknown inherited ruling {id}"
                )))
            }
        }
    }
    Ok(resolved)
}

/// A withdrawal that named a unique ruling stays in force even if a future
/// answer restarts numbering. Resolve older bare ids at their ledger position,
/// not against rulings recorded after the withdrawal.
pub(super) fn resolve_recorded_withdrawals(
    records: &[SpecDecisionRecord],
    sources: &[(String, String)],
) -> Result<BTreeSet<String>, ManagerOpError> {
    let mut resolved = BTreeSet::new();
    let mut before = 0;
    for record in records {
        if record.trigger.as_deref() == Some(SPEC_RULING_WITHDRAWAL_TRIGGER) {
            let ids = spec_withdrawn_ruling_ids(std::slice::from_ref(record))?;
            let active =
                super::refire::fold_refire_ruling_records(sources[..before].to_vec(), true);
            let aliases =
                ruling_aliases(active.iter().flat_map(|(_, text)| ruling_text_chunks(text)));
            for id in ids {
                match aliases.get(&id) {
                    Some(matches) if matches.len() == 1 => resolved.extend(matches.iter().cloned()),
                    Some(_) => {}
                    None => {
                        resolved.insert(id);
                    }
                }
            }
        }
        if record.kind != SpecDecisionKind::Override {
            before += 1;
        }
    }
    Ok(resolved)
}

pub(super) fn set_aside_explicit_supersessions(sources: &mut [(String, String)]) {
    static SUPERSEDES: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:^|\(|;\s+)(?:this ruling )?supersedes (R[0-9]{1,4})\s*(?:[;:).]|$)")
            .expect("explicit supersession grammar")
    });
    let mut active = BTreeMap::<String, BTreeMap<String, (usize, usize)>>::new();
    let mut removed = BTreeSet::new();
    for (record, (_, body)) in sources.iter().enumerate() {
        let items = ruling_text_chunks(body);
        for item in &items {
            let Some((_, original)) = projected_ruling_label(item) else {
                continue;
            };
            let title = original.lines().next().unwrap_or_default();
            let title = if let Some(number) = super::refire::markdown_ruling_number(title) {
                title[number.len() + 1..].trim_start()
            } else if let Some(id) = ruling_paragraph_id(original) {
                title.strip_prefix(&id).map_or(title, |rest| {
                    rest.trim_start_matches(['.', ':', ')']).trim_start()
                })
            } else {
                title
            };
            let code = inline_markdown_code_ranges(title);
            for capture in SUPERSEDES.captures_iter(title) {
                let at = capture.get(1).expect("supersession target").start();
                if code.iter().any(|span| span.contains(&at)) {
                    continue;
                }
                let alias = capture[1].to_ascii_uppercase();
                if active.get(&alias).is_some_and(|targets| targets.len() == 1) {
                    removed.extend(
                        active
                            .remove(&alias)
                            .into_iter()
                            .flat_map(|ids| ids.into_values()),
                    );
                }
            }
        }
        for (index, item) in items.into_iter().enumerate() {
            if let Some((id, alias)) = ruling_paragraph_id(item).zip(local_id(item)) {
                let earlier = active.entry(alias).or_default().insert(id, (record, index));
                // A supplied file's id is stable across revisions. Once a later
                // copy replaces it, superseding that copy must not restore the old one.
                removed.extend(earlier.filter(|(source, _)| *source != record));
            }
        }
    }
    for (record, (_, body)) in sources.iter_mut().enumerate() {
        if !removed.iter().any(|(source, _)| *source == record) {
            continue;
        }
        *body = ruling_text_chunks(body)
            .into_iter()
            .enumerate()
            .filter_map(|(index, item)| (!removed.contains(&(record, index))).then_some(item))
            .collect::<Vec<_>>()
            .join("\n\n");
    }
}
