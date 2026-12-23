//! Human-readable slugs for mason task branch names and evidence keys.
//!
//! Task branches embed a short slug of the task description
//! (`alfonso/task/<task-id>-<slug>`), and evidence snapshots key files
//! off a slug of the consult id. Non-alphanumeric runs collapse to one
//! dash, leading and trailing dashes are trimmed, overlong slugs are
//! cut to 48 characters, and empty input falls back to `"task"`.

pub(super) fn slugify(value: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in value.to_lowercase().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_matches('-');
    let slug: String = trimmed.chars().take(48).collect();
    if slug.is_empty() {
        "task".to_string()
    } else {
        slug
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugify_matches_ts() {
        assert_eq!(slugify("Fix the Bug!"), "fix-the-bug");
        assert_eq!(slugify("   "), "task");
        assert_eq!(slugify(""), "task");
        assert_eq!(slugify("a".repeat(60).as_str()).len(), 48);
        assert_eq!(
            slugify("--leading--and--trailing--"),
            "leading-and-trailing"
        );
    }
}
