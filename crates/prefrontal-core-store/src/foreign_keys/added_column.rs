use super::sql_tokens;

/// Recognize `alters` ALTER TABLE statements that each appended one non-key
/// column. SQLite inserts a definition before any table constraints and leaves
/// the rest of the CREATE TABLE text alone. Only nullable columns and simple
/// literal defaults are recognized; unfamiliar definitions keep the normal
/// foreign-key checks.
pub(super) fn adds_columns_without_foreign_key(before: &str, after: &str, alters: usize) -> bool {
    let before: Vec<_> = sql_tokens(before).collect();
    let after: Vec<_> = sql_tokens(after).collect();
    let Some(added_count) = after.len().checked_sub(before.len()).filter(|n| *n > 0) else {
        return false;
    };
    let start = before
        .iter()
        .zip(&after)
        .take_while(|(a, b)| a == b)
        .count();
    let end = start + added_count;
    if after[end..] != before[start..] {
        return false;
    }
    let added = &after[start..end];
    let definitions = if let Some(definitions) = added.strip_prefix(&[","]) {
        definitions
    } else if start > 0 && before[start - 1] == "," {
        // The comma before an existing table constraint matched the comma
        // before the new column, so the inserted range ends with a comma.
        let Some(definitions) = added.strip_suffix(&[","]) else {
            return false;
        };
        definitions
    } else {
        return false;
    };
    let mut definitions = definitions.split(|token| *token == ",");
    definitions.clone().count() == alters && definitions.all(simple_column)
}

fn simple_column(definition: &[&str]) -> bool {
    let [name, affinity, rest @ ..] = definition else {
        return false;
    };
    if !simple_column_name(name)
        || !["INTEGER", "REAL", "TEXT", "BLOB", "NUMERIC"]
            .iter()
            .any(|t| affinity.eq_ignore_ascii_case(t))
    {
        return false;
    }
    let rest = match rest {
        [] => return true,
        [not, null, rest @ ..]
            if not.eq_ignore_ascii_case("NOT") && null.eq_ignore_ascii_case("NULL") =>
        {
            rest
        }
        _ => rest,
    };
    matches!(rest, [default, value @ ..] if default.eq_ignore_ascii_case("DEFAULT") && literal(value))
}

fn simple_column_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !["rowid", "oid", "_rowid_"]
            .iter()
            .any(|alias| name.eq_ignore_ascii_case(alias))
}

fn literal(tokens: &[&str]) -> bool {
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    match tokens {
        [value] => {
            digits(value)
                || value.eq_ignore_ascii_case("NULL")
                || (value.len() >= 2 && value.starts_with('\'') && value.ends_with('\''))
        }
        ["+" | "-", value] => digits(value),
        _ => false,
    }
}
