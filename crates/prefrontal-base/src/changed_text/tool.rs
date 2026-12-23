//! `changed_text` as a model-facing tool: its name, description and argument
//! schema. Core serves it to sidekick lead and review sessions; each call
//! runs on the [`super::Attempt`] core bound to the calling session.

use serde_json::{json, Value};

pub const TOOL_NAME: &str = "changed_text";

pub fn tool_description() -> &'static str {
    "Capture the changed comments and prose of one change in a Git checkout, and read them page by page. \
Create a capture with `repo` and `subject`. `repo` is an absolute path inside the checkout. `subject.kind` is `staged` (the index against HEAD), \
`uncommitted` (HEAD against the working tree, untracked files included), `commit` (a revision against its first parent, or against `parent` N), \
`range` (`from`..`to`; `merge_base: true` for from...to), or `files` (whole files named in `paths`, at the working tree or at `revision`). \
`paths` narrows the capture to literal paths, folders or globs. \
The reply lists every changed file and what happened to it, and gives `review_mode`: `direct` (the first page of changed comments is included; review them) \
or `handoff` (too large for one session, or in another checkout). Each page lists, per file, its `targets`: every changed comment block or prose sentence, \
with an id, its lines and its exact text, without the surrounding code. \
Read more with `capture_id`: pass `page` with the previous reply's `page.next` cursor until it is null, or `lookup` {path, start, end} \
for the captured text around a comment. Large files keep only their changed hunks and the context around them; a lookup outside those says so. \
Earlier captures stay readable. Read-only."
}

pub fn tool_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "cursor": {
                "type": "string",
                "description": "Continue a reply too large to return at once. Pass the previous page's next as the arguments, that is this cursor alone, unchanged. Join the pages' text in order to get the whole reply."
            },
            "capture_id": {
                "type": "string",
                "description": "Read the held capture. Excludes repo, subject, paths, expect and include_strings."
            },
            "repo": {
                "type": "string",
                "description": "Absolute path of a directory or file inside the checkout to capture."
            },
            "subject": {
                "type": "object",
                "description": "What to capture. kind staged: index vs HEAD. uncommitted: HEAD vs worktree, untracked files included. commit: revision vs its first parent (or parent N). range: from..to (merge_base true for from...to). files: whole files named in paths, at the worktree or at revision.",
                "properties": {
                    "kind": {"type": "string", "enum": ["staged", "uncommitted", "commit", "range", "files"]},
                    "revision": {"type": "string"},
                    "parent": {"type": "integer", "minimum": 1},
                    "from": {"type": "string"},
                    "to": {"type": "string"},
                    "merge_base": {"type": "boolean"}
                },
                "required": ["kind"]
            },
            "paths": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Literal paths, directories or globs that scope the capture. Never revision strings or prose words."
            },
            "expect": {
                "type": "object",
                "additionalProperties": false,
                "properties": {"subject_line": {"type": "string"}},
                "required": ["subject_line"],
                "description": "Refuse the capture unless the tip commit's title is this line."
            },
            "include_strings": {
                "type": "boolean",
                "description": "Also review user-facing string literals. Only when the request asks for them."
            },
            "page": {
                "type": "object",
                "additionalProperties": false,
                "description": "The cursor a previous reply returned in page.next, unchanged.",
                "properties": {
                    "capture_id": {"type": "string"},
                    "file": {"type": "string"},
                    "hunk": {"type": "integer", "minimum": 0},
                    "line": {"type": "integer", "minimum": 0}
                },
                "required": ["capture_id", "file", "hunk", "line"]
            },
            "lookup": {
                "type": "object",
                "additionalProperties": false,
                "description": "Captured text of any file in the capture, lines start..=end (1-based; whole file by default).",
                "properties": {
                    "path": {"type": "string"},
                    "start": {"type": "integer", "minimum": 1},
                    "end": {"type": "integer", "minimum": 1}
                },
                "required": ["path"]
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Capture fields decode into call arguments; `Attempt::continue_result`
    /// handles transport cursors before capture dispatch.
    #[test]
    fn the_schema_names_only_fields_the_tool_decodes() {
        let args: super::super::Args = serde_json::from_value(json!({
            "capture_id": "ct_x",
            "repo": "/r",
            "subject": {"kind": "range", "from": "a", "to": "b", "merge_base": true},
            "paths": ["src"],
            "expect": {"subject_line": "t"},
            "include_strings": true,
            "page": {"capture_id": "ct_x", "file": "a.rs", "hunk": 0, "line": 1},
            "lookup": {"path": "a.rs", "start": 1, "end": 2}
        }))
        .unwrap();
        assert!(args.page.is_some() && args.lookup.is_some());
        let schema = tool_schema();
        let mut names = schema["properties"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(
            names,
            [
                "capture_id",
                "cursor",
                "expect",
                "include_strings",
                "lookup",
                "page",
                "paths",
                "repo",
                "subject"
            ]
        );
        cortexkit_role_tool_provider::catalog::schema_digest(&schema)
            .expect("a flat schema the tool-provider contract accepts");
    }
}
