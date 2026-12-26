//! How preparation names a command from the settings outside the service's own log.
//!
//! Such a command can hold a token or a private address anywhere in its text, and what
//! preparation reports goes into the worker's prompt, to the head and into a file in the Git
//! folder. There it is only named by its place in the list and its program.

/// Stands for the program when a command starts with shell syntax instead of one.
const SHELL: &str = "sh";
const MAX_PROGRAM_CHARS: usize = 64;

pub(super) fn configured(index: usize, command: &str) -> String {
    format!("setup command {} ({})", index + 1, program(command))
}

/// The file name of the program a command starts, after any variable assignments. In doubt it's
/// the shell: a wrong guess could show the part of the command that has to stay private.
fn program(command: &str) -> String {
    let mut rest = command.trim_start();
    while let Some((word, after)) = first_word(rest) {
        if is_assignment(rest) {
            rest = after.trim_start();
            continue;
        }
        let name = word.rsplit('/').next().unwrap_or_default();
        let plain = !name.is_empty()
            && !word.contains('=')
            && name.chars().count() <= MAX_PROGRAM_CHARS
            && name
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '-' | '+'));
        if plain {
            return name.to_owned();
        }
        break;
    }
    SHELL.to_owned()
}

fn is_assignment(text: &str) -> bool {
    let Some((name, _)) = text.split_once('=') else {
        return false;
    };
    let name = name.strip_suffix('+').unwrap_or(name);
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.bytes().all(|b| b == b'_' || b.is_ascii_alphanumeric())
}

/// The first word as the shell reads it, without its quotes, and the text after it. `None` if
/// there is no word, or if the shell would do more with it than remove quotes.
fn first_word(text: &str) -> Option<(String, &str)> {
    let mut word = String::new();
    let mut quote = None;
    let mut chars = text.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        match (quote, c) {
            (Some(open), _) if c == open => quote = None,
            (Some('\''), _) => word.push(c),
            (_, '\\') => match chars.next()? {
                (_, '\n') => {}
                (_, escaped) => word.push(escaped),
            },
            (_, '`') => return None,
            (_, '$') if chars.peek().is_some_and(|(_, next)| *next == '(') => return None,
            (None, '\'' | '"') => quote = Some(c),
            (None, _) if c.is_whitespace() => return Some((word, &text[at..])),
            (None, ';' | '&' | '|' | '<' | '>' | '(' | ')') => return None,
            _ => word.push(c),
        }
    }
    (quote.is_none() && !text.is_empty()).then_some((word, ""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_configured_command_is_named_by_its_place_and_program_only() {
        for (command, name) in [
            ("bun install --token=marker", "bun"),
            ("NPM_TOKEN=marker /opt/tools/npm ci", "npm"),
            (
                "A='x marker' B=\"y marker\" C=z\\ marker ./setup.sh",
                "setup.sh",
            ),
            ("TOKEN=marker\nyarn install", "yarn"),
            ("\"$HOME/bin/tool\" marker", "tool"),
            ("curl https://user:marker@registry.example/x", "curl"),
            // The shell's own syntax comes before a program, or in the middle of the word.
            ("TOKEN=$(echo marker) npm ci", "sh"),
            ("TOKEN=\"$(echo \"a marker\")\" npm ci", "sh"),
            ("TOKEN=marker;npm ci", "sh"),
            ("TOKEN='marker npm ci", "sh"),
            ("<marker npm ci", "sh"),
            ("# marker", "sh"),
            ("$marker", "sh"),
            ("TOKEN=marker", "sh"),
            ("TOKENS[0]=/marker npm ci", "sh"),
        ] {
            assert_eq!(program(command), name, "{command}");
            assert_eq!(configured(1, command), format!("setup command 2 ({name})"));
        }
    }
}
