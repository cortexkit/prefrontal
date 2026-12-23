use super::*;

fn ended(code: &str) -> Result<String, StageError> {
    Err(StageError {
        detail: None,
        code: code.into(),
        message: String::new(),
        transient: None,
    })
}

#[test]
fn a_submit_through_core_is_the_reply_even_when_the_run_wrote_no_text() {
    let submitted = json!({"ranges": []});
    for result in [
        Ok(String::new()),
        Ok("prose".into()),
        ended("no_output"),
        ended("max_steps"),
        ended("send_timeout"),
    ] {
        assert_eq!(
            turn_reply(result, Some(submitted.clone())).unwrap(),
            submitted.to_string()
        );
    }
    assert_eq!(
        turn_reply(ended("no_output"), None).unwrap_err().code,
        "no_output"
    );
}

#[test]
fn a_submit_through_core_survives_a_provider_failure() {
    let submitted = json!({"ranges": []});
    assert_eq!(
        turn_reply(ended("provider_error"), Some(submitted.clone())).unwrap(),
        submitted.to_string()
    );
}

#[test]
fn a_submit_through_core_survives_a_limit_stop() {
    let submitted = json!({"ranges": []});
    for code in ["output_limit", "budget_exhausted", "context_ceiling"] {
        assert_eq!(
            turn_reply(ended(code), Some(submitted.clone())).unwrap(),
            submitted.to_string()
        );
    }
}
