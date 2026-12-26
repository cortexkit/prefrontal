//! Recorded examples of the text each view renders.
//!
//! `tests/fixtures/render-examples/` in `prefrontal-core-module` holds one folder per view. A case is an
//! input, `<case>.input.json`, and the exact text the renderer gives for it,
//! `<case>.output.txt`. A case whose call also decides something, such as a
//! message id or which worker to resume, keeps that decision in
//! `<case>.state_after.json`: a wrong decision can hide behind correct text.
//!
//! Record the outputs and decisions again after an intended change, then review
//! the difference like any other change:
//!
//! `UPDATE_RENDER_EXAMPLES=1 cargo nextest run -p prefrontal-runtime-tests --test it -E 'test(/^(render|state_after)_/)'`

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use serde_json::Value;

const UPDATE: &str = "UPDATE_RENDER_EXAMPLES";

pub struct Example {
    pub id: String,
    pub input: Value,
    dir: PathBuf,
}

fn updating() -> bool {
    std::env::var_os(UPDATE).is_some()
}

fn view_dir(view: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/tests/fixtures/render-examples")
        .join(view)
}

pub fn example(view: &str, id: &str) -> Example {
    let dir = view_dir(view);
    let path = dir.join(format!("{id}.input.json"));
    let input = fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    Example {
        id: id.to_owned(),
        input: serde_json::from_slice(&input)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display())),
        dir,
    }
}

/// Every example of `view`: `text_cases` record text only, `decision_cases`
/// record a decision too. The folder must hold exactly these cases, so a file
/// that no test compares, or a case that lost its files, fails.
pub fn examples(view: &str, text_cases: &[&str], decision_cases: &[&str]) -> Vec<Example> {
    if !updating() {
        let present = fs::read_dir(view_dir(view))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<BTreeSet<_>>();
        let expected = text_cases
            .iter()
            .chain(decision_cases)
            .flat_map(|id| [format!("{id}.input.json"), format!("{id}.output.txt")])
            .chain(
                decision_cases
                    .iter()
                    .map(|id| format!("{id}.state_after.json")),
            )
            .collect::<BTreeSet<_>>();
        assert_eq!(
            present, expected,
            "the {view} examples and the test's cases differ"
        );
    }
    text_cases
        .iter()
        .chain(decision_cases)
        .map(|id| example(view, id))
        .collect()
}

impl Example {
    fn text_path(&self) -> PathBuf {
        self.dir.join(format!("{}.output.txt", self.id))
    }

    pub fn recorded_text(&self) -> String {
        fs::read_to_string(self.text_path()).unwrap()
    }

    /// Compare `actual` with the recorded text byte for byte.
    pub fn check_text(&self, actual: &str) {
        if updating() {
            return fs::write(self.text_path(), actual).unwrap();
        }
        assert_eq!(
            actual,
            self.recorded_text(),
            "{} renders differently; if you meant that, record it with {UPDATE}=1",
            self.id
        );
    }

    /// Compare `actual` with the recorded decision.
    pub fn check_state(&self, actual: &Value) {
        let path = self.dir.join(format!("{}.state_after.json", self.id));
        if updating() {
            let text = format!("{}\n", serde_json::to_string_pretty(actual).unwrap());
            return fs::write(path, text).unwrap();
        }
        assert_eq!(
            actual,
            &serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap(),
            "{} decides differently; if you meant that, record it with {UPDATE}=1",
            self.id
        );
    }
}
