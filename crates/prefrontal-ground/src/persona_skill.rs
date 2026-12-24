//! How strongly a persona wants a skill, and how the skill reaches its agent.

use serde::Serialize;

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, Serialize,
)]
#[serde(rename_all = "lowercase")]
pub enum PersonaNeed {
    Optional,
    Recommended,
    #[default]
    Mandatory,
}

impl PersonaNeed {
    pub fn is_mandatory(&self) -> bool {
        *self == Self::Mandatory
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SkillDelivery {
    Pinned,
    #[default]
    Search,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, Serialize)]
pub struct PersonaSkill<D = SkillDelivery> {
    pub skill: String,
    pub need: PersonaNeed,
    pub default_delivery: D,
}
