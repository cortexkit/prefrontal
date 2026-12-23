use std::path::{Component, Path};

use serde::{Deserialize, Serialize};

/// One caller-selected job. Unknown fields, including a second lane key, are
/// rejected rather than silently changing which job runs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Task {
    Review {
        review: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        files: Option<Vec<String>>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        root: Option<String>,
    },
    Map {
        map: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        root: Option<String>,
    },
    Explore {
        explore: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        root: Option<String>,
    },
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Lane {
    Review,
    Map,
    Explore,
}

impl Lane {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Review => "review",
            Self::Map => "map",
            Self::Explore => "explore",
        }
    }

    pub fn role(self) -> &'static str {
        match self {
            Self::Review => "sidekick.reviewer",
            Self::Map => "sidekick.map",
            Self::Explore => "sidekick.explore",
        }
    }

    pub fn workload(self) -> &'static str {
        match self {
            Self::Review => "sidekick.reviewer",
            Self::Map => "sidekick.map",
            Self::Explore => "sidekick.reader",
        }
    }

    /// Minimum model capability for the lane. Keep the demand low enough to
    /// avoid routing routine reads to a more expensive model.
    pub fn iq(self) -> u8 {
        match self {
            Self::Review => 35,
            Self::Map => 45,
            Self::Explore => 50,
        }
    }
}

impl Task {
    pub fn lane(&self) -> Lane {
        match self {
            Self::Review { .. } => Lane::Review,
            Self::Map { .. } => Lane::Map,
            Self::Explore { .. } => Lane::Explore,
        }
    }

    pub fn text(&self) -> &str {
        match self {
            Self::Review { review, .. } => review,
            Self::Map { map, .. } => map,
            Self::Explore { explore, .. } => explore,
        }
    }

    pub fn root(&self) -> Option<&Path> {
        match self {
            Self::Review { root, .. } | Self::Map { root, .. } | Self::Explore { root, .. } => {
                root.as_deref().map(Path::new)
            }
        }
    }
}

/// Check the entire call before any task can route, capture or open a session.
pub fn validate_tasks(tasks: &[Task]) -> Result<(), String> {
    if !(1..=6).contains(&tasks.len()) {
        return Err("tasks must contain 1 to 6 tasks".into());
    }
    for (index, task) in tasks.iter().enumerate() {
        let reason = if task.text().trim().is_empty() {
            Some("lane text must not be blank")
        } else if let Task::Review {
            files: Some(files), ..
        } = task
        {
            (files.is_empty()
                || files.iter().any(|entry| {
                    let path = Path::new(entry);
                    entry.trim().is_empty()
                        || path.has_root()
                        || path
                            .components()
                            .any(|part| matches!(part, Component::Prefix(_) | Component::ParentDir))
                }))
            .then_some("files must be a non-empty array of non-blank repository-relative entries")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(format!("task {}: {reason}", index + 1));
        }
        if task.root().is_some_and(|root| {
            root.as_os_str().to_string_lossy().trim().is_empty() || !root.is_absolute()
        }) {
            return Err(format!(
                "task {}: root must be a non-blank absolute path",
                index + 1
            ));
        }
    }
    Ok(())
}
