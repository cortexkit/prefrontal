/// The operator-facing reason for a provider refusal, naming the provider:
/// "Anthropic refused the input on safety grounds".
pub fn provider_refusal_reason(provider: &str) -> String {
    format!(
        "{} refused the input on safety grounds",
        provider_display_name(provider)
    )
}

/// How an operator-facing sentence names a provider id: "Anthropic", "OpenAI",
/// "Google", "Provider xai", or "The provider" when the id is empty.
pub fn provider_display_name(provider: &str) -> String {
    let provider = provider.trim();
    match provider.to_ascii_lowercase().as_str() {
        "anthropic" | "anthropic-platform" => "Anthropic".to_string(),
        "openai" | "openai-platform" | "openai-chatgpt" | "chatgpt" => "OpenAI".to_string(),
        "google" | "gemini" | "google-codeassist" | "vertex" => "Google".to_string(),
        "" => "The provider".to_string(),
        _ => format!("Provider {provider}"),
    }
}

/// Which provider families route like Anthropic: the `anthropic` id itself, its
/// paid `anthropic-platform` key variants, and Google's Anthropic-compatible
/// `antigravity-claude` models. Cache policy and spend metering key off this.
pub fn is_anthropic_family_from_parts(provider: &str, model: &str) -> bool {
    is_first_party_anthropic(provider)
        || (provider == "google" && model.starts_with("antigravity-claude"))
}

/// Whether a run goes to Anthropic's own API, on a subscription or an API key.
/// Runners list the API keys under their own provider name, `anthropic-platform`.
pub fn is_first_party_anthropic(provider: &str) -> bool {
    provider == "anthropic" || is_anthropic_platform_provider(provider)
}

/// The routing providers for the paid Anthropic API keys (`anthropic-platform`,
/// `anthropic-platform-<name>`). They borrow `anthropic`'s cache rows and run on
/// Anthropic's API, so they cache like `anthropic`; those keys are metered, so
/// losing the prompt cache would multiply their spend.
fn is_anthropic_platform_provider(provider: &str) -> bool {
    provider == "anthropic-platform" || provider.starts_with("anthropic-platform-")
}

pub fn is_anthropic_family(route_key: &str) -> bool {
    if let Some((provider, model)) = route_key.split_once('/') {
        is_anthropic_family_from_parts(provider, model)
    } else {
        route_key.starts_with("google/antigravity-claude")
    }
}

pub fn normalize_llm_runner_model_id<'a>(_provider: &str, _model_id: &'a str) -> Option<&'a str> {
    // The engine (broca) owns moniker translation now: its resolution-time
    // normalizer maps -fast to the base slug plus service_tier "priority" and
    // knows which providers mint aliases. Stripping here would eat the moniker
    // before the engine can translate it, silently downgrading priority-tier
    // sends to the standard tier. Model ids pass through verbatim.
    None
}
