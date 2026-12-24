use serde::{Deserialize, Serialize};

use super::error::SayError;

pub const MEDIA_LIMIT: usize = 8;

impl Input {
    pub fn parse(value: serde_json::Value) -> Result<Self, SayError> {
        let input: Self = serde_json::from_value(value).map_err(|_| SayError::InvalidArguments)?;
        if input.media.len() > MEDIA_LIMIT
            || (input.done && input.key.is_none())
            || input
                .key
                .as_deref()
                .is_some_and(|key| key.len() > 64 || !crate::notify::valid_key(key))
        {
            return Err(SayError::InvalidArguments);
        }
        Ok(input)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    #[default]
    Chat,
    Info,
    Attention,
    Urgent,
}

impl From<Level> for cortexkit_role_tool_display::message::MessageLevel {
    fn from(level: Level) -> Self {
        match level {
            Level::Chat => Self::Chat,
            Level::Info => Self::Info,
            Level::Attention => Self::Attention,
            Level::Urgent => Self::Urgent,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub text: String,
    pub reply_to: Option<i64>,
    pub quote: Option<String>,
    #[serde(default)]
    pub media: Vec<Media>,
    #[serde(default)]
    pub level: Level,
    pub key: Option<String>,
    #[serde(default)]
    pub done: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Media {
    Path {
        path: String,
        name: Option<String>,
    },
    Artifact {
        artifact_id: String,
    },
    Link {
        url: String,
        title: Option<String>,
        description: Option<String>,
    },
    Diff {
        repo: String,
        commit: Option<String>,
        range: Option<String>,
        pr: Option<i64>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json};

    #[test]
    fn call_key_and_mixed_media_fields_are_not_caller_inputs() {
        for value in [
            json!({"text": "Hello", "clientId": "not-a-call-key"}),
            json!({"text": "Hello", "media": [{"path": "a", "url": "https://example.com"}]}),
            json!({"text": "Hello", "media": [{"path": "a", "title": "not supported"}]}),
        ] {
            assert!(from_value::<Input>(value).is_err());
        }
        let input = from_value::<Input>(json!({"text": "Hello"})).unwrap();
        assert_eq!(input.level, Level::Chat);
        assert!(!input.done);
    }
}
