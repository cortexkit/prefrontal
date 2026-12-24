use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct TemplateChoices {
    pub templates: Vec<TemplateChoice>,
}

#[derive(Debug, Deserialize)]
pub struct TemplateChoice {
    pub name: String,
    pub version: u64,
    pub title: Option<String>,
    pub purpose: Option<String>,
    pub requires: TemplateRequirements,
    pub params: Vec<TemplateParam>,
    made_by: Option<TemplateMakers>,
}

impl TemplateChoice {
    pub fn agent_instantiable(&self) -> Option<bool> {
        self.made_by.as_ref().map(|makers| makers.agents)
    }
}

#[derive(Debug, Deserialize)]
struct TemplateMakers {
    #[serde(default)]
    agents: bool,
}

#[derive(Debug, Deserialize)]
pub struct TemplateRequirements {
    pub modules: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct TemplateParam {
    pub name: String,
    /// Basal currently answers `true` for every setting, including one with a
    /// default, so this does not say whether a caller must supply a value.
    pub required: bool,
    /// Whether the manifest gives this setting a `default`, which Basal uses
    /// when a caller leaves the setting out. Any `default` member counts, even
    /// `null`.
    #[serde(default, rename = "default", deserialize_with = "present")]
    pub has_default: bool,
}

impl TemplateChoice {
    /// Whether some setting has no default, so Automations serves the flow
    /// only as a template to instantiate, with no per-Fonso copy to ensure.
    pub fn has_setting_without_default(&self) -> bool {
        self.params.iter().any(|param| !param.has_default)
    }
}

fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| true)
}
