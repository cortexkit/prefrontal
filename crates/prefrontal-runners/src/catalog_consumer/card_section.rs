use prefrontal_core::causes::phrases::{self as p, Names, Text};

use crate::catalog_generation::CatalogPin;

pub(crate) enum PackageLine {
    Persona,
    PersonaNeeded,
    Skill,
    Role,
}

#[derive(Debug)]
pub(crate) struct ReviewLine {
    legacy: String,
    localized: Option<Vec<(String, Text)>>,
}

fn owned(text: Text) -> Text {
    match text {
        Text::Phrase(phrase) => Text::Phrase(phrase.with_module("prefrontal")),
        _ => text,
    }
}

impl ReviewLine {
    pub(crate) fn package(pin: &CatalogPin, summary: &str, kind: PackageLine) -> Self {
        let name = &pin.name;
        let version = &pin.version;
        let (legacy, label, words) = match kind {
            PackageLine::Persona => (
                "Persona",
                format!("Persona {name} {version}:"),
                p::install_persona(name, version),
            ),
            PackageLine::PersonaNeeded => (
                "Persona dependency",
                format!("Persona {name} {version}, which another one builds on:"),
                p::install_persona_needed(name, version),
            ),
            PackageLine::Skill => (
                "Skill",
                format!("Skill {name} {version}:"),
                p::install_skill(name, version),
            ),
            PackageLine::Role => (
                "Role",
                format!("Role for workers {name} {version}:"),
                p::install_role(name, version),
            ),
        };
        let legacy = pin.install_card_line(legacy, summary);
        let summary_chars = summary.chars().count();
        let summary = summary.split_whitespace().collect::<Vec<_>>().join(" ");
        let localized = (summary_chars <= 400
            && p::clean(&summary, 400) == summary
            && p::clean(name, 400) == *name
            && p::clean(version, 400) == *version)
            .then(|| {
                let mut parts = vec![owned(words)];
                let english = if summary.is_empty() {
                    label
                } else {
                    let english = format!("{label} {summary}");
                    parts.push(Text::written(summary));
                    english
                };
                vec![(english, Text::joined("sentences", parts))]
            });
        Self { legacy, localized }
    }

    pub(super) fn github(legacy: String) -> Self {
        Self {
            legacy,
            localized: None,
        }
    }

    pub(super) fn scripts(mut self, paths: &[String]) -> Self {
        if paths.is_empty() {
            return self;
        }
        self.legacy.push_str("\n  Can run these scripts: ");
        self.legacy.push_str(&paths.join(", "));
        let names = Names::new(paths, paths.len());
        if names.names != paths {
            self.localized = None;
        } else if let Some(lines) = &mut self.localized {
            lines.push((
                format!("Can run these scripts: {}", p::forms::names(&names)),
                owned(p::runs_scripts(&names)),
            ));
        }
        self
    }
}

pub(super) fn section(lines: Vec<ReviewLine>, accepts_words: bool) -> (String, Option<Text>) {
    if accepts_words {
        let localized: Option<Vec<_>> =
            lines.iter().map(|line| line.localized.as_deref()).collect();
        if let Some(localized) = localized {
            let (english, words): (Vec<_>, Vec<_>) =
                localized.into_iter().flatten().cloned().unzip();
            let words = Text::joined("lines", words);
            if words.check().is_ok() {
                return (english.join("\n"), Some(words));
            }
        }
    }
    (
        lines
            .into_iter()
            .map(|line| line.legacy)
            .collect::<Vec<_>>()
            .join("\n"),
        None,
    )
}
