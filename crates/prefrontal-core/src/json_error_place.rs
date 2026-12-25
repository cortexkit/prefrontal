/// Say where a JSON decode failed without repeating its input. `serde_json` quotes the
/// value or member it refused, so its own text can hold words of a message or of a
/// model's reply, and people send their logs along with a report.
pub fn json_error_place(error: &serde_json::Error) -> String {
    let category = match error.classify() {
        serde_json::error::Category::Io => "io",
        serde_json::error::Category::Syntax => "syntax",
        serde_json::error::Category::Data => "data",
        serde_json::error::Category::Eof => "eof",
    };
    // A value that was already parsed, as from `serde_json::from_value`, has no place.
    if error.line() == 0 {
        return format!("{category} error");
    }
    format!(
        "{category} error at line {} column {}",
        error.line(),
        error.column()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_place_and_never_the_refused_input() {
        #[derive(Debug, serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            #[allow(dead_code)]
            count: u64,
        }
        for input in [
            r#"{"count":"marker words"}"#,
            r#"{"marker words":1}"#,
            r#"{"count":1} marker words"#,
        ] {
            let error = serde_json::from_str::<Reply>(input).unwrap_err();
            let place = json_error_place(&error);
            assert!(!place.contains("marker"), "{place}");
            assert!(place.contains("line 1 column "), "{place}");
        }
        let error = serde_json::from_str::<Reply>(r#"{"count":"marker words"}"#).unwrap_err();
        assert!(
            error.to_string().contains("marker words"),
            "serde_json no longer quotes its input: {error}"
        );
        assert!(json_error_place(&error).starts_with("data error at "));
        let error = serde_json::from_value::<Reply>(serde_json::json!({"marker words": 1}));
        assert_eq!(json_error_place(&error.unwrap_err()), "data error");
    }
}
