/// How much of an addressed message a delivery should show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderMode {
    Idle,
    Busy,
}

/// Render one untrusted GitHub value inside a wake digest without letting it
/// escape the digest's quoted/value context.
pub fn sanitize_wake_value(text: &str) -> String {
    text.replace('<', "\u{2039}")
        .replace(['"', '`'], "'")
        .replace(['\n', '\r'], " ")
}

/// A one-line ask question for wake headers and summaries, capped at 160 characters.
pub fn truncate_wake_question(question: &str) -> String {
    let flattened = question.split_whitespace().collect::<Vec<_>>().join(" ");
    if flattened.chars().count() > 160 {
        format!("{}...", flattened.chars().take(157).collect::<String>())
    } else {
        flattened
    }
}

/// The account name a GitHub login refers to, without the `[bot]` suffix that
/// GitHub App accounts carry in some API responses but not others. The REST
/// API spells an App's account `cubic-dev-ai[bot]` while GraphQL authors spell
/// the same account `cubic-dev-ai`, and PLEX forwards whichever form its
/// source produced. Configured suppression lists may be written either way.
fn github_account_name(login: &str) -> &str {
    let login = login.trim();
    let suffix = "[bot]";
    match login.len().checked_sub(suffix.len()) {
        Some(split)
            if login.is_char_boundary(split) && login[split..].eq_ignore_ascii_case(suffix) =>
        {
            login[..split].trim_end()
        }
        _ => login,
    }
}

/// Whether two GitHub logins name the same account: case-insensitive, and
/// `name` matches `name[bot]` in either direction.
pub fn github_logins_match(left: &str, right: &str) -> bool {
    let left = github_account_name(left);
    !left.is_empty() && left.eq_ignore_ascii_case(github_account_name(right))
}

/// Render the actor set PLEX observed for an event after removing identities
/// that the destination project treats as echoes.
pub fn render_actor_logins(
    actor_logins: Option<&[String]>,
    suppressed_logins: &[String],
) -> String {
    let Some(actor_logins) = actor_logins else {
        return "(actors unknown)".to_owned();
    };

    let mut visible = actor_logins
        .iter()
        .filter(|actor| {
            !suppressed_logins
                .iter()
                .any(|login| github_logins_match(login, actor))
        })
        .map(|actor| sanitize_wake_value(actor))
        .collect::<Vec<_>>();
    let hidden_count = visible.len().saturating_sub(5);
    visible.truncate(5);

    if visible.is_empty() {
        return "(no actors)".to_owned();
    }
    if hidden_count > 0 {
        visible.push(format!("+{hidden_count}"));
    }
    format!("({})", visible.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wake_actor_renderer_omits_echoes_caps_names_and_marks_unknown_actors() {
        let actors = [
            "cubic-dev-ai".to_owned(),
            "greptile-apps".to_owned(),
            "one".to_owned(),
            "two".to_owned(),
            "three".to_owned(),
            "four".to_owned(),
            "five".to_owned(),
        ];
        assert_eq!(
            render_actor_logins(Some(&actors), &["greptile-apps".to_owned()]),
            "(cubic-dev-ai, one, two, three, four, +1)"
        );
        assert_eq!(render_actor_logins(None, &[]), "(actors unknown)");
    }

    #[test]
    fn github_logins_match_ignores_case_and_the_bot_suffix_in_either_direction() {
        assert!(github_logins_match("cubic-dev-ai", "cubic-dev-ai[bot]"));
        assert!(github_logins_match("Cubic-Dev-AI[BOT]", "cubic-dev-ai"));
        assert!(github_logins_match("greptile-apps", "GREPTILE-APPS"));
        assert!(!github_logins_match("cubic-dev-ai", "cubic-dev-ai-2[bot]"));
        assert!(!github_logins_match("[bot]", ""));
        assert!(!github_logins_match("", ""));
        assert_eq!(
            render_actor_logins(
                Some(&["cubic-dev-ai[bot]".to_owned(), "one".to_owned()]),
                &["cubic-dev-ai".to_owned()]
            ),
            "(one)"
        );
    }

    #[test]
    fn wake_value_sanitizer_neutralizes_actor_delimiters() {
        assert_eq!(
            sanitize_wake_value("review<bot\"`\nnext"),
            "review‹bot'' next"
        );
    }
}
