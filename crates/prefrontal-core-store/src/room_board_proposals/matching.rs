use super::Item;

fn word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn placement(text: &str) -> bool {
    text.split(|c| !word(c)).any(|w| {
        w == "KEEP" || w.eq_ignore_ascii_case("placed") || w.eq_ignore_ascii_case("placement")
    })
}

fn is_hash(token: &str) -> bool {
    (7..=40).contains(&token.len())
        && token.bytes().all(|b| b.is_ascii_hexdigit())
        && token.bytes().any(|b| b.is_ascii_digit())
        && token.bytes().any(|b| b.is_ascii_alphabetic())
}

/// Every id-shaped token in `text`, with the byte offset where it starts.
fn hash_spans(text: &str) -> Vec<(usize, &str)> {
    let mut spans = Vec::new();
    let mut start = None;
    let end = std::iter::once((text.len(), ' '));
    for (at, c) in text.char_indices().chain(end) {
        match (word(c), start) {
            (true, None) => start = Some(at),
            (false, Some(from)) => {
                let token = &text[from..at];
                if is_hash(token) {
                    spans.push((from, token));
                }
                start = None;
            }
            _ => {}
        }
    }
    spans
}

pub(super) fn has_hash(text: &str) -> bool {
    text.split(|c| !word(c)).any(is_hash)
}

pub(super) enum Match<'a> {
    Same {
        id: &'a str,
    },
    Newer {
        module: &'a str,
        id: &'a str,
        old: String,
    },
}

/// Product names and exceptional binary names, besides the id and `ck-<id>`.
const ALIASES: &[(&str, &[&str])] = &[
    ("striatum", &["routing"]),
    ("basal", &["flows", "automations"]),
    ("broca", &["llm runner", "model runner"]),
    (
        "prefrontal",
        &[
            "agent coordination",
            "prefrontal-core",
            "ck-prefrontal-core",
        ],
    ),
    ("colliculus", &["voice and media"]),
    ("astrocyte", &["spending tracker"]),
    ("occipital", &["chat views"]),
    ("thalamus-harness", &["third-party harnesses"]),
    ("entorhinal", &["agents and projects"]),
    ("cerebellum", &["browser and computer use"]),
    ("plexus", &["service connections"]),
    ("cingulate", &["approvals"]),
    ("callosum", &["connected devices"]),
    ("fusiform", &["model catalog"]),
    ("engram", &["backup and restore"]),
    ("claustrum", &["credential vault"]),
    ("magic-context", &["magic context", "ck-mc"]),
];

/// Formatting a card may put between a module name and its build: spaces,
/// code spans, bold, italics and strikethrough.
const MARKUP: &[char] = &[' ', '\t', '`', '*', '_', '~'];

/// Small words a card may put between a module name and its build, as in
/// "AFT card `c3333333`" or "prefrontal hotfix `a111111111`".
const FILLER: &[&str] = &[
    "card",
    "build",
    "hotfix",
    "fix",
    "release",
    "version",
    "commit",
    "is",
    "now",
    "at",
    "on",
    "to",
    "the",
    "new",
    "latest",
    "placed",
    "placement",
    "landed",
];

/// At most this many small words may stand between a module name and its build.
const MAX_FILLER: usize = 2;

fn module_names(module: &str) -> Vec<String> {
    let module = module.to_ascii_lowercase();
    let aliases = ALIASES
        .iter()
        .find_map(|(id, names)| (*id == module).then_some(*names))
        .unwrap_or_default();
    aliases
        .iter()
        .map(|name| name.to_string())
        .chain([format!("ck-{module}"), module])
        .collect()
}

type Names<'m> = Vec<(&'m str, Vec<String>)>;
type Build<'m> = (&'m str, String);

/// Only the name beside a hash or the heading of its build field can identify
/// the build's module. Other module mentions don't count.
fn tied_builds<'m>(text: &str, names: &Names<'m>, card: bool) -> Vec<Build<'m>> {
    let text = text.to_ascii_lowercase();
    hash_spans(&text)
        .into_iter()
        .filter_map(|(start, hash)| {
            let before = &text[..start];
            let module = subject(before, names)
                .or_else(|| card.then(|| card_subject(before, names)).flatten())?;
            Some((module, hash.to_owned()))
        })
        .collect()
}

/// The module named at the end of `before`, allowing markup and up to
/// `MAX_FILLER` small words after the name.
fn subject<'m>(before: &str, names: &Names<'m>) -> Option<&'m str> {
    let before = before.trim_end_matches(MARKUP);
    let before = before.strip_suffix('(').unwrap_or(before);
    let before = before.trim_end_matches(MARKUP);
    let mut before = before.strip_suffix(':').unwrap_or(before);
    for _ in 0..=MAX_FILLER {
        before = before.trim_end_matches(MARKUP);
        // A placement may spell out the product and id as "Spending Tracker (astrocyte)".
        if let Some((label, name)) = parenthesized_name(before) {
            let module = exact_name(name, names)?;
            let other = named_at_end(label, names);
            return (other.is_none_or(|other| other == module) && !label.ends_with('@'))
                .then_some(module);
        }
        if let Some(module) = named_at_end(before, names) {
            return Some(module);
        }
        let filler = before.trim_end_matches(char::is_alphanumeric).len();
        if !FILLER.contains(&&before[filler..]) {
            return None;
        }
        before = &before[..filler];
    }
    None
}

fn parenthesized_name(text: &str) -> Option<(&str, &str)> {
    let (label, name) = text.strip_suffix(')')?.rsplit_once('(')?;
    Some((label.trim_end_matches(MARKUP), name.trim_matches(MARKUP)))
}

fn exact_name<'m>(text: &str, names: &Names<'m>) -> Option<&'m str> {
    names
        .iter()
        .find_map(|(module, aliases)| aliases.iter().any(|name| name == text).then_some(*module))
}

/// A separate build field belongs to its placement heading, not to whichever
/// module was mentioned most recently elsewhere in the post.
fn card_subject<'m>(before: &str, names: &Names<'m>) -> Option<&'m str> {
    let (heading, field) = before.rsplit_once('\n')?;
    if !matches!(field.trim_matches(MARKUP), "build:" | "commit:") {
        return None;
    }
    let heading = heading.lines().next_back()?.trim_matches(MARKUP);
    let name = ["keep:", "keep ", "placement:", "placement card:", "placed:"]
        .into_iter()
        .find_map(|prefix| heading.strip_prefix(prefix))?
        .trim_matches(MARKUP);
    if let Some((label, name)) = parenthesized_name(name) {
        let module = exact_name(name, names)?;
        return (exact_name(label, names) == Some(module)).then_some(module);
    }
    exact_name(name, names)
}

/// The module whose longest matching name ends `before` as a whole word.
/// "@AFT" addresses an agent and never names AFT as the subject of a build.
fn named_at_end<'m>(before: &str, names: &Names<'m>) -> Option<&'m str> {
    let before = before
        .strip_suffix("'s")
        .or_else(|| before.strip_suffix("\u{2019}s"))
        .unwrap_or(before);
    names
        .iter()
        .filter_map(|(module, names)| {
            names
                .iter()
                .filter(|name| {
                    before.strip_suffix(name.as_str()).is_some_and(|rest| {
                        !rest.ends_with(|c: char| c.is_alphanumeric() || c == '-')
                            && !rest.trim_end_matches(MARKUP).ends_with('@')
                    })
                })
                .map(|name| (name.len(), *module))
                .max()
        })
        .max_by_key(|(len, _)| *len)
        .map(|(_, module)| module)
}

fn same_hash(left: &str, right: &str) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

/// Short and long prefixes of the same hash agree; unrelated hashes do not
/// say which one is the replacement.
fn unambiguous<'t>(hashes: &[&'t str]) -> Option<&'t str> {
    let longest = hashes.iter().copied().max_by_key(|hash| hash.len())?;
    hashes
        .iter()
        .all(|hash| longest.starts_with(hash))
        .then_some(longest)
}

pub(super) struct PostBuilds<'m> {
    names: Names<'m>,
    tied: Vec<Build<'m>>,
    replacements: Vec<Build<'m>>,
}

impl<'m> PostBuilds<'m> {
    pub(super) fn new(text: &str, module_ids: &[&'m str]) -> Self {
        let mut names = Names::new();
        for id in ALIASES.iter().map(|(id, _)| *id).chain(
            module_ids
                .iter()
                .copied()
                .filter(|id| !id.is_empty() && !id.eq_ignore_ascii_case("prefrontal-core")),
        ) {
            if !names
                .iter()
                .any(|(other, _)| other.eq_ignore_ascii_case(id))
            {
                names.push((id, module_names(id)));
            }
        }
        let placed = placement(text);
        let tied = tied_builds(text, &names, placed);
        let replacements = if placed {
            replacements(&tied)
        } else {
            Vec::new()
        };
        Self {
            names,
            tied,
            replacements,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.tied.is_empty()
    }

    pub(super) fn compare(&self, item: &Item, allow_same: bool) -> Option<Match<'_>> {
        let mut item_builds = tied_builds(&item.text, &self.names, false);
        if let Some(follow_up) = &item.follow_up {
            item_builds.extend(tied_builds(follow_up, &self.names, false));
        }
        let item_has = |module, id: &str| {
            item_builds
                .iter()
                .any(|(other, old)| *other == module && same_hash(id, old))
        };
        if allow_same {
            for (module, id) in &self.tied {
                if item_has(*module, id) {
                    return Some(Match::Same { id });
                }
            }
        }
        self.replacements.iter().find_map(|(module, id)| {
            // A build already named by the item can't replace itself, even
            // when the board owner wrote the post and can't get a same-hash notice.
            if item_has(*module, id) {
                return None;
            }
            let (_, old) = item_builds.iter().find(|(other, _)| other == module)?;
            Some(Match::Newer {
                module,
                id,
                old: old.clone(),
            })
        })
    }
}

/// Multiple unrelated builds of a module don't say which one replaces an older build.
fn replacements<'m>(tied: &[Build<'m>]) -> Vec<Build<'m>> {
    let mut builds = Vec::new();
    let mut seen = Vec::new();
    for (module, _) in tied {
        if seen.contains(module) {
            continue;
        }
        seen.push(*module);
        let hashes = tied
            .iter()
            .filter(|(other, _)| other == module)
            .map(|(_, hash)| hash.as_str())
            .collect::<Vec<_>>();
        if let Some(build) = unambiguous(&hashes) {
            builds.push((*module, build.to_owned()));
        }
    }
    builds
}
