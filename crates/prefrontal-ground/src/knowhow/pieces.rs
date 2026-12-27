//! Pre-send text cuts for both ranking providers.

use std::num::NonZeroUsize;

use prefrontal_core_store::knowhow_vectors::PieceKind;

use super::{online_catalog, Skill};

pub(super) const KINDS: [PieceKind; 2] = [PieceKind::TitleAndSummary, PieceKind::WholeSkill];

pub(super) fn text(skill: &Skill, kind: PieceKind, max_input_tokens: NonZeroUsize) -> String {
    text_at_byte_limit(skill, kind, input_limit_bytes(max_input_tokens))
}

pub(super) fn text_at_byte_limit(skill: &Skill, kind: PieceKind, byte_limit: usize) -> String {
    let mut text = if skill.source == online_catalog::SOURCE {
        format!(
            "{}\n{}\n{}",
            skill.name.as_deref().unwrap_or_default(),
            skill.title,
            skill.oneliner
        )
    } else {
        format!("{}\n{}", skill.title, skill.oneliner)
    };
    if kind == PieceKind::WholeSkill {
        text.push_str("\n\n");
        text.push_str(&skill.body);
    }
    text.truncate(prefix(&text, byte_limit).len());
    text
}

/// Approximate the token budget without a model tokenizer. Cut before hashing
/// so the cache records the exact text submitted to the provider.
pub fn cut_at_input_limit(text: &str, max_input_tokens: NonZeroUsize) -> &str {
    prefix(text, input_limit_bytes(max_input_tokens))
}

fn input_limit_bytes(max_input_tokens: NonZeroUsize) -> usize {
    max_input_tokens.get().saturating_mul(3)
}

pub(super) fn shorter_prefix(text: &str, byte_limit: usize) -> Option<&str> {
    let cut = prefix(text, byte_limit);
    (!cut.is_empty() && cut.len() < text.len()).then_some(cut)
}

fn prefix(text: &str, byte_limit: usize) -> &str {
    let mut end = byte_limit.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_cut_uses_three_bytes_per_token_at_a_utf8_boundary() {
        let limit = NonZeroUsize::new(2).unwrap();
        assert_eq!(cut_at_input_limit("012345678", limit), "012345");
        assert_eq!(cut_at_input_limit("abcdeéfg", limit), "abcde");
        assert_eq!(cut_at_input_limit("éabc", limit), "éabc");
        assert_eq!(
            cut_at_input_limit("raw text", NonZeroUsize::MAX),
            "raw text"
        );
    }
}
