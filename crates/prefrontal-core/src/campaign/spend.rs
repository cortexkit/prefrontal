use serde::{Deserialize, Serialize};

/// Routing's list rates in USD per million tokens, frozen at route admission.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallPrice {
    pub input: Option<f64>,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
    pub output: Option<f64>,
    pub reasoning: Option<f64>,
    pub quota_multiplier: Option<f64>,
}

impl CallPrice {
    /// Without a reasoning breakdown, combined output is priceable only when
    /// both output components have the same rate.
    pub fn price_reported(
        &self,
        input: u64,
        read: u64,
        write: u64,
        output: u64,
        thinking: Option<u64>,
    ) -> (Option<u64>, Option<u64>) {
        if output > 0 && thinking.is_none() && self.reasoning != self.output {
            return (None, None);
        }
        self.price(input, read, write, output, thinking.unwrap_or(0))
    }
    pub fn price(
        &self,
        input: u64,
        read: u64,
        write: u64,
        output: u64,
        thinking: u64,
    ) -> (Option<u64>, Option<u64>) {
        if thinking > output {
            return (None, None);
        }
        let mut list = 0.0;
        for (tokens, rate) in [
            (input, self.input),
            (read, self.cache_read),
            (write, self.cache_write),
            (output - thinking, self.output),
            (thinking, self.reasoning),
        ] {
            if tokens == 0 {
                continue;
            }
            let Some(rate) = rate.filter(|r| r.is_finite() && *r >= 0.0) else {
                return (None, None);
            };
            // $/million tokens is also microdollars/token.
            list += tokens as f64 * rate;
        }
        let micros =
            |n: f64| (n.is_finite() && n >= 0.0 && n < u64::MAX as f64).then(|| n.round() as u64);
        (
            micros(list),
            self.quota_multiplier
                .filter(|m| m.is_finite() && *m > 0.0)
                .and_then(|m| micros(list / m)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpendGroup {
    pub phase: String,
    pub role: String,
    pub calls: u64,
    pub input_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    pub thinking_tokens: u64,
    pub billed_microunits: Option<u64>,
    pub price_weighted_microunits: Option<u64>,
    /// Calls in this group whose provider reported no usage. They are counted
    /// as calls, and their tokens are not part of the token sums beside them,
    /// because a zero there would read as a measured zero.
    #[serde(default)]
    pub usage_unknown_calls: u64,
}

/// What the store can still say about a campaign's model calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CampaignSpend {
    /// The calls are stored. An empty list says that there were none.
    ByRole(Vec<SpendGroup>),
    /// Retention deleted the calls and kept their sums.
    Kept(KeptSpend),
}

/// The sums that outlive a campaign's model calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptSpend {
    /// Always true: tells a reader of the structured view that a breakdown
    /// existed, so its absence doesn't mean that nothing was spent.
    pub details_expired: bool,
    pub calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl CampaignSpend {
    pub fn text(&self) -> String {
        match self {
            Self::ByRole(groups) => spend_text(groups),
            Self::Kept(kept) => format!(
                "Spend: {} model calls, {} tokens in, {} tokens out. What each role spent is no longer kept.",
                kept.calls,
                tokens(kept.input_tokens),
                tokens(kept.output_tokens),
            ),
        }
    }
}

/// The spend that work show prints while the calls are stored: one line per phase
/// and role, then the total. The structured groups travel beside it. A price
/// is "unknown" when any call in it had no known rate, never a guessed zero.
pub fn spend_text(groups: &[SpendGroup]) -> String {
    if groups.is_empty() {
        return "Spend: no model calls recorded yet.".into();
    }
    // Under a cent, two decimals would print a real spend as $0.00.
    let usd = |micros: Option<u64>| match micros {
        None => "unknown".to_owned(),
        Some(m) if m < 10_000 => format!("${:.4}", m as f64 / 1e6),
        Some(m) => format!("${:.2}", m as f64 / 1e6),
    };
    let line = |name: &str, g: &SpendGroup| {
        let mut text = format!(
            "\n- {name}: {} {}, tokens {} input, {} cache read, {} cache write, {} output ({} thinking); list {}, plan-adjusted {}",
            g.calls,
            if g.calls == 1 { "call" } else { "calls" },
            tokens(g.input_tokens),
            tokens(g.cache_read_tokens),
            tokens(g.cache_write_tokens),
            tokens(g.output_tokens),
            tokens(g.thinking_tokens),
            usd(g.billed_microunits),
            usd(g.price_weighted_microunits),
        );
        if g.usage_unknown_calls > 0 {
            text.push_str(&format!(
                "\n  - {} of these {} ended without reporting usage, so the token counts and prices above leave {} out",
                g.usage_unknown_calls,
                if g.calls == 1 { "call" } else { "calls" },
                if g.usage_unknown_calls == 1 { "it" } else { "them" },
            ));
        }
        text
    };
    let sum = |pick: fn(&SpendGroup) -> Option<u64>| {
        groups
            .iter()
            .try_fold(0u64, |total, g| Some(total.saturating_add(pick(g)?)))
    };
    let total = SpendGroup {
        phase: String::new(),
        role: String::new(),
        calls: groups.iter().map(|g| g.calls).sum(),
        input_tokens: groups.iter().map(|g| g.input_tokens).sum(),
        cache_read_tokens: groups.iter().map(|g| g.cache_read_tokens).sum(),
        cache_write_tokens: groups.iter().map(|g| g.cache_write_tokens).sum(),
        output_tokens: groups.iter().map(|g| g.output_tokens).sum(),
        thinking_tokens: groups.iter().map(|g| g.thinking_tokens).sum(),
        billed_microunits: sum(|g| g.billed_microunits),
        price_weighted_microunits: sum(|g| g.price_weighted_microunits),
        usage_unknown_calls: groups.iter().map(|g| g.usage_unknown_calls).sum(),
    };
    let mut text = String::from(
        "Spend by phase and role (plan-adjusted divides the list price by the provider's measured plan multiplier):",
    );
    for g in groups {
        text.push_str(&line(&format!("{} / {}", g.phase, g.role), g));
    }
    text.push_str(&line("total", &total));
    text
}

/// A token count short enough to scan: exact below ten thousand, then k or M.
fn tokens(n: u64) -> String {
    match n {
        0..=9_999 => n.to_string(),
        10_000..=999_999 => format!("{:.0}k", n as f64 / 1e3),
        _ => format!("{:.1}M", n as f64 / 1e6),
    }
}
