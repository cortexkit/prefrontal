use crate::op_error::ManagerOpError;

/// Refuse unframed notices before either transport can present them as user messages.
pub fn require_system_reminder(text: &str) -> Result<(), ManagerOpError> {
    if text.starts_with("<system-reminder>") && text.ends_with("</system-reminder>") {
        Ok(())
    } else {
        Err(ManagerOpError::executor(
            "non-user delivery requires a system-reminder envelope".to_owned(),
        ))
    }
}

fn neutralize_system_reminder_delimiters(body: &str) -> String {
    const OPENING: &[u8] = b"<system-reminder";
    const CLOSING: &[u8] = b"</system-reminder";

    let bytes = body.as_bytes();
    let mut safe = String::with_capacity(body.len());
    let mut cursor = 0;
    while cursor < bytes.len() {
        let is_delimiter = bytes[cursor] == b'<'
            && [OPENING, CLOSING].iter().any(|prefix| {
                bytes
                    .get(cursor..cursor + prefix.len())
                    .is_some_and(|candidate| candidate.eq_ignore_ascii_case(prefix))
            });
        if is_delimiter {
            safe.push('‹');
            cursor += 1;
        } else {
            let character = body[cursor..]
                .chars()
                .next()
                .expect("cursor stays on a character boundary");
            safe.push(character);
            cursor += character.len_utf8();
        }
    }
    safe
}

pub fn system_reminder(body: &str) -> String {
    // Notice text can come from tools; keep it from opening or closing its wrapper.
    let body = neutralize_system_reminder_delimiters(body);
    format!("<system-reminder>\n{body}\n</system-reminder>")
}
