//! Typed prompt sidecar selectors and deterministic variant resolution.
//!
//! A bundle's base prompt is the `PERSONA.md` body. Sidecar files supply
//! replacement prompts for a specific model, provider, or grand family, plus a
//! typed generic fallback:
//!
//! - `prompt.model.<encoded-model>.md`: exact `provider/model` (with `/`
//!   encoded as `--` in the filename)
//! - `prompt.provider.<provider>.md`
//! - `prompt.family.<family>.md`
//! - `prompt.generic.md`
//!
//! Selectors are typed: the filename declares which axis it matches, so model,
//! provider, family, and generic selectors can never collide with each other.
//! Untyped sidecars (`prompt.gpt.md`) are rejected rather than inferred.
//! Matching is case-insensitive via canonical lowercase normalization, and
//! exactly one prompt is selected: variants replace the base prompt, never
//! concatenate onto it.

use super::manifest::{failure_class, ManifestFailure};

/// A typed prompt selector, normalized to canonical lowercase form.
/// The `Ord` derive gives variant maps a deterministic iteration order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum PromptSelector {
    /// Exact `provider/model-id` route.
    Model(String),
    /// Canonical provider id.
    Provider(String),
    /// Canonical grand-family id.
    Family(String),
    /// Typed generic sidecar fallback.
    Generic,
}

impl PromptSelector {
    /// Stable label used in load reports and invitation records.
    pub fn label(&self) -> String {
        match self {
            PromptSelector::Model(id) => format!("model:{id}"),
            PromptSelector::Provider(id) => format!("provider:{id}"),
            PromptSelector::Family(id) => format!("family:{id}"),
            PromptSelector::Generic => "generic".to_string(),
        }
    }
}

const PROMPT_PREFIX: &str = "prompt.";
const MD_SUFFIX: &str = ".md";

/// Classify a bundle file name.
///
/// Returns `None` when the file does not claim the prompt namespace (it is not
/// a `prompt.*` file) and is therefore not a sidecar at all. Returns
/// `Some(Err(..))` when the file claims the prompt namespace but does not
/// match the typed grammar: such files fail the bundle instead of being
/// silently ignored or fuzzily inferred.
pub fn parse_prompt_filename(name: &str) -> Option<Result<PromptSelector, ManifestFailure>> {
    let lower = name.to_lowercase();
    if !lower.starts_with(PROMPT_PREFIX) {
        return None;
    }
    let untyped = |message: String| {
        Some(Err(ManifestFailure::new(
            failure_class::UNTYPED_PROMPT_SIDECAR,
            message,
        )))
    };
    if !lower.ends_with(MD_SUFFIX) || lower.len() <= PROMPT_PREFIX.len() + MD_SUFFIX.len() {
        return untyped(format!("`{name}` is not a typed prompt sidecar"));
    }
    let inner = &lower[PROMPT_PREFIX.len()..lower.len() - MD_SUFFIX.len()];
    if inner == "generic" {
        return Some(Ok(PromptSelector::Generic));
    }
    let typed = |selector: fn(String) -> PromptSelector, id: &str, axis: &str| {
        if id.is_empty() {
            untyped(format!("`{name}` has an empty {axis} selector id"))
        } else {
            Some(Ok(selector(id.to_string())))
        }
    };
    if let Some(id) = inner.strip_prefix("model.") {
        // Exact model ids encode `/` as `--` because `/` cannot appear in a
        // file name; decode back to the canonical `provider/model` form.
        return typed(PromptSelector::Model, &id.replace("--", "/"), "model");
    }
    if let Some(id) = inner.strip_prefix("provider.") {
        return typed(PromptSelector::Provider, id, "provider");
    }
    if let Some(id) = inner.strip_prefix("family.") {
        return typed(PromptSelector::Family, id, "family");
    }
    untyped(format!(
        "`{name}` is an untyped prompt sidecar; use prompt.model.<id>.md, \
         prompt.provider.<id>.md, prompt.family.<id>.md, or prompt.generic.md"
    ))
}

/// The seated model identity used for variant resolution. Ids are the
/// canonical ids exported by model facts; `grand_family_id` is optional
/// because family facts may be absent for a route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatedModelIdentity {
    pub provider_id: String,
    pub model_id: String,
    pub grand_family_id: Option<String>,
}

/// The outcome of variant resolution: which variant won and its content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedPrompt<'a> {
    /// Stable variant label: `model:<id>`, `provider:<id>`, `family:<id>`,
    /// `generic`, or `base`.
    pub variant: String,
    pub content: &'a str,
}

/// Resolve the prompt for a seated model with deterministic precedence:
/// exact model > provider > grand family > generic sidecar > base body.
/// Exactly one prompt is returned; variants are replacements.
pub fn select_prompt<'a>(
    variants: &'a [(PromptSelector, String)],
    base_prompt: &'a str,
    seated: &SeatedModelIdentity,
) -> SelectedPrompt<'a> {
    let provider = seated.provider_id.trim().to_ascii_lowercase();
    let model = seated.model_id.trim().to_ascii_lowercase();
    let family = seated
        .grand_family_id
        .as_deref()
        .map(|value| value.trim().to_ascii_lowercase());
    let exact = format!("{provider}/{model}");

    let lookup = |wanted: &PromptSelector| -> Option<&'a str> {
        variants
            .iter()
            .find(|(selector, _)| selector == wanted)
            .map(|(_, content)| content.as_str())
    };

    let mut candidates: Vec<PromptSelector> = vec![
        PromptSelector::Model(exact),
        PromptSelector::Provider(provider),
    ];
    if let Some(family) = family {
        candidates.push(PromptSelector::Family(family));
    }
    candidates.push(PromptSelector::Generic);

    for selector in candidates {
        if let Some(content) = lookup(&selector) {
            return SelectedPrompt {
                variant: selector.label(),
                content,
            };
        }
    }
    SelectedPrompt {
        variant: "base".to_string(),
        content: base_prompt,
    }
}
