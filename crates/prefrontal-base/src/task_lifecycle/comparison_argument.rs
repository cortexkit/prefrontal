//! The `comparison` argument of settle and restamp: the id a refusal gave for the exact
//! differences the caller now accepts.

use serde_json::Value;

/// True for text that has the form of a comparison id.
fn is_comparison_id(value: &str) -> bool {
    value.strip_prefix("cmp_").is_some_and(|digest| {
        digest.len() == 16
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

/// The comparison id in `args`, or why it can't be used with the other arguments.
/// Shared by the tool's argument check and by the operations it calls.
pub fn parse(args: &Value, restamp: bool) -> Result<Option<&str>, &'static str> {
    let given = |name: &str| args.get(name).filter(|value| !value.is_null());
    let Some(id) = given("comparison") else {
        return Ok(None);
    };
    let id = id
        .as_str()
        .filter(|id| is_comparison_id(id))
        .ok_or("comparison must be the cmp_ id from a refusal.")?;
    if given("unintegrated").is_some_and(|value| value != false)
        || given("git_effect_policy").is_some_and(|policy| policy == "accept_unintegrated")
    {
        return Err("comparison can't be combined with unintegrated.");
    }
    // In a settle, left_out can also name internal documents. That only keeps them out
    // of the main checkout and says nothing about the compared files.
    let names_compared_files = |path: &Value| {
        restamp
            || !path
                .as_str()
                .is_some_and(crate::internal_docs::is_internal_doc_left_out)
    };
    let lists_files = |name: &str| given(name).and_then(Value::as_array);
    if lists_files("merged_with_changes").is_some_and(|paths| !paths.is_empty())
        || lists_files("left_out").is_some_and(|paths| paths.iter().any(names_compared_files))
    {
        return Err(
            "comparison already names every differing file, so leave out left_out and merged_with_changes.",
        );
    }
    let has_text = |name: &str| {
        given(name)
            .and_then(Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
    };
    if !has_text("merged_ref") || !(has_text("notes") || has_text("reason")) {
        return Err("comparison needs merged_ref and notes.");
    }
    Ok(Some(id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn comparison_argument_refuses_everything_that_would_contradict_it() {
        let valid = json!({"comparison": "cmp_0123456789abcdef", "merged_ref": "main", "notes": "reviewed"});
        assert_eq!(parse(&valid, false), Ok(Some("cmp_0123456789abcdef")));
        assert_eq!(parse(&json!({"left_out": ["a.rs"]}), false), Ok(None));
        for (field, value, refusal) in [
            ("comparison", json!("cmp_0123"), "cmp_ id"),
            ("comparison", json!("0123456789abcdef"), "cmp_ id"),
            ("comparison", json!(["cmp_0123456789abcdef"]), "cmp_ id"),
            ("unintegrated", json!(true), "unintegrated"),
            ("merged_with_changes", json!(["a.rs"]), "already names"),
            ("left_out", json!(["a.rs"]), "already names"),
            ("merged_ref", json!(" "), "merged_ref and notes"),
            ("notes", Value::Null, "merged_ref and notes"),
        ] {
            let mut args = valid.clone();
            args[field] = value;
            let error = parse(&args, false).unwrap_err();
            assert!(error.contains(refusal), "{field}: {error}");
        }
        // A document that settle would copy is not one of the compared files.
        let mut with_document = valid;
        with_document["left_out"] = json!([".cortexkit/internal-docs/plan.md"]);
        assert!(parse(&with_document, false).is_ok());
        assert!(parse(&with_document, true).is_err());
    }
}
