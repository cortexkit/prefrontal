//! Prefrontal-authored head instructions that require a tool in the plan.

macro_rules! registry {
    ($($name:ident => [$($tool:literal),*], $fallback:literal;)+) => {
        #[derive(Clone, Copy)]
        pub enum HeadText { $($name),+ }

        pub const ENTRIES: &[HeadText] = &[$(HeadText::$name),+];

        impl HeadText {
            pub fn tools(self) -> &'static [&'static str] {
                match self { $(Self::$name => &[$($tool),*]),+ }
            }

            pub fn when_available(self, served: impl Fn(&str) -> bool, original: impl FnOnce() -> String) -> String {
                if self.tools().iter().all(|tool| served(tool)) {
                    original()
                } else {
                    match self { $(Self::$name => $fallback.to_owned()),+ }
                }
            }
        }
    }
}

registry! {
    CapabilityPin => ["knowhow"], "This capability's guide can't be opened in this chat.";
    SkillPin => ["knowhow"], "This skill's instructions can't be opened in this chat.";
    CompletionPointer => ["work"], "The full result is stored, but it can't be opened in this chat.";
    PeerReply => ["peer_send"], "This chat can't reply to the sender directly.";
    PeerRead => ["peer_inbox"], "The rest of this message can't be opened in this chat.";
    RoomBacklog => ["room_wait"], "Older unread posts aren't shown here.";
    ReviewReply => ["review"], "Act on the notes, then tell the person in chat what you changed.";
    QuestionReply => ["work"], "This chat can't send an answer to this question.";
    QuestionPause => ["work"], "This chat can't pause the request.";
    Clarification => ["ask"], "The person asked for clarification. Answer in this chat.";
    AskSource => ["ask", "work"], "The full request isn't shown here.";
    InboxExcerpt => ["inbox"], "This notice was cut to fit, and the full text can't be opened in this chat.";
    CompletionExcerpt => ["work"], "This result was cut to fit, and the full text can't be opened in this chat.";
}

pub fn accepted_tools(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &str,
) -> Result<Option<std::collections::BTreeSet<String>>, prefrontal_core_store::CoreStoreError> {
    Ok(store
        .runner_head_binding(agent)?
        .filter(|binding| binding.adopted_at_ms.is_some())
        .map(|binding| {
            super::plan::composed_tool_names(&binding.plan, super::plan::CORE_PROVIDER)
                .map(str::to_owned)
                .collect()
        }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_selects_tool_free_variants_for_toolless_and_ask_only_heads() {
        for served in [&[][..], &["ask"][..]] {
            for entry in ENTRIES {
                let text =
                    entry.when_available(|tool| served.contains(&tool), || entry.tools().join(" "));
                if entry.tools().iter().all(|tool| served.contains(tool)) {
                    assert_eq!(text, entry.tools().join(" "));
                } else {
                    assert_ne!(text, entry.tools().join(" "));
                }
                for tool in crate::runner_head_tools::TOOLS
                    .iter()
                    .filter(|tool| !served.contains(tool))
                {
                    assert!(
                        !text
                            .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                            .any(|word| &word == tool),
                        "{text} names {tool}"
                    );
                }
            }
        }
    }
}
