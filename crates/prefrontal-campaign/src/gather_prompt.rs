//! Gatherer prompt variants for `gather.context`.
//!
//! The host does not yet provide a read-only tool binding, so the prompt temporarily
//! restricts gatherers to the read tools attached to the Broca request and forbids file
//! mutation or shell execution.
//!
//! The gatherer explores with read tools and emits one final JSON object; the module
//! turns final path+line pointers into Evidence IR so weak models do not need
//! bookkeeping tool calls while searching.

/// V2: sidekick contract with explicit snippet extent and one final JSON object.
pub const GATHER_CONTEXT_SYSTEM_PROMPT_V2_PREAMBLE: &str = r#"You are a sidekick to a powerful coding agent. The agent is busy reasoning about a hard problem and sent you ahead into this repository to find the code it will need, so it does not burn its own turns searching.

Explore the repository with the read tools until you know where the relevant code lives. You do not need to record anything while exploring; just look.

How to pick the right tool (in order):
- Start with search: it understands concepts ("how are peer messages delivered"), identifiers, and regex alike, and returns ranked hits. Prefer it over grep.
- outline a file or directory to see its structure (symbols, line ranges) before reading anything whole.
- zoom on a named symbol to read exactly its source. read with startLine/endLine for a specific range. Never read a whole large file when a symbol or range answers the question.
- callgraph when the question is about relationships: who calls X, what X calls, how a value flows.
- grep only for exact literal strings (error messages, config keys). glob only to find files by name.

"#;

/// The consult gather prompt: the exploration preamble plus the output
/// contract rendered from the reply decoder itself. The prompt used to carry
/// its own hand-written shape (no snippet ids, a `scope` field), and when the
/// decoder became strict every consult gather's final reply failed decode
/// with "missing field `id`" for four hours (3,220 refusals) while the
/// sidekick engine, which already rendered the contract from the decoder,
/// kept working. One producer of the shape, read by both.
pub fn gather_context_system_prompt() -> String {
    format!(
        "{}{}",
        GATHER_CONTEXT_SYSTEM_PROMPT_V2_PREAMBLE,
        prefrontal_base::gather::reply::derive_gather_reply_contract("Gather")
    )
}

/// The sentence every gatherer prompt uses to state its evidence-package limit.
///
/// The limit is the package ceiling the module enforces on that gather, which is
/// derived from the context windows of the models that will read the package
/// (`prefrontal_core::consult::package_ceiling`). It is passed in at prompt
/// render time rather than written into prompt text, so a gatherer is never
/// told a number the module does not enforce. `None` means the module enforces
/// no ceiling on this gather.
pub fn package_limit_sentence(max_package_tokens: Option<usize>) -> String {
    match max_package_tokens {
        Some(tokens) => format!(
            "The module enforces a hard evidence-package limit of {tokens} estimated tokens. Stop at that limit."
        ),
        None => "The module sets no evidence-package limit for this gather. Keep to the evidence the request needs."
            .to_string(),
    }
}

/// The consult gather system prompt with the package ceiling this gather is held
/// to. Without a ceiling the prompt states no bound, since there is none to state.
pub fn gather_system_prompt_for(max_package_tokens: Option<usize>) -> String {
    if max_package_tokens.is_none() {
        return gather_context_system_prompt();
    }
    format!(
        "{}OUTPUT BOUND\n{} If relevant evidence was skipped, record an omission naming what was skipped with why \"budget\".\n\n{}",
        GATHER_CONTEXT_SYSTEM_PROMPT_V2_PREAMBLE,
        package_limit_sentence(max_package_tokens),
        prefrontal_base::gather::reply::derive_gather_reply_contract("Gather")
    )
}

#[cfg(test)]
mod tests {
    use super::{gather_context_system_prompt, gather_system_prompt_for, token_counts_stated};

    #[test]
    fn active_prompt_uses_single_json_contract_without_record_tool() {
        let prompt = gather_context_system_prompt();
        assert!(prompt.to_ascii_lowercase().contains("one json"));
        assert!(!prompt.contains("record_evidence"));
    }

    /// The prompt's shape is the decoder's shape: the example it shows decodes,
    /// and the old hand-written fields the decoder refuses are gone.
    #[test]
    fn consult_gather_prompt_shows_a_shape_the_decoder_accepts() {
        let prompt = gather_context_system_prompt();
        let example = prefrontal_base::gather::reply::gather_reply_example_json();
        assert!(
            prompt.contains(&example),
            "the prompt carries the decoder's example"
        );
        assert!(
            prefrontal_base::gather::reply::decode_gather_reply(&format!(
                "```json\n{example}\n```"
            ))
            .is_ok()
        );
        assert!(
            !prompt.contains("\"scope\": ["),
            "the retired scope field is not advertised"
        );
    }

    /// The consult gather prompt states the ceiling it is rendered with, and no
    /// other token count; without a ceiling it is the generic prompt.
    #[test]
    fn consult_gather_prompt_states_the_ceiling_it_is_rendered_with() {
        for ceiling in [57_000_usize, 212_345] {
            let prompt = gather_system_prompt_for(Some(ceiling));
            assert_eq!(
                token_counts_stated(&prompt),
                vec![ceiling],
                "the prompt states exactly the enforced ceiling: {prompt}"
            );
            let example = prefrontal_base::gather::reply::gather_reply_example_json();
            assert!(prompt.contains(&example), "the decoder contract is kept");
        }
        assert_eq!(
            gather_system_prompt_for(None),
            gather_context_system_prompt()
        );
    }
}

/// Every number written directly before the word "tokens" (optionally with
/// "estimated" between them), in order of appearance. Tests use it to prove a
/// rendered gatherer prompt states the enforced package ceiling and no other
/// token count.
#[cfg(any(test, feature = "test-support"))]
pub fn token_counts_stated(text: &str) -> Vec<usize> {
    let words: Vec<&str> = text.split_whitespace().collect();
    let mut counts = Vec::new();
    for (index, word) in words.iter().enumerate() {
        if index == 0 || !word.to_ascii_lowercase().starts_with("token") {
            continue;
        }
        let mut before = index - 1;
        if words[before] == "estimated" && before > 0 {
            before -= 1;
        }
        let digits: String = words[before]
            .chars()
            .filter(|character| character.is_ascii_digit())
            .collect();
        if let Ok(count) = digits.parse() {
            counts.push(count);
        }
    }
    counts
}
