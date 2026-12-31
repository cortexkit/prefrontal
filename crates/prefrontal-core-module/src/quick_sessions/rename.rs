use super::*;
use prefrontal_core_store::quick_sessions::RenameResult;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rename {
    #[serde(rename = "request_key")]
    _request_key: String,
    id: String,
    title: Value,
}

impl Service {
    pub(super) async fn rename(&self, params: Value, port: &dyn SessionPort) -> Reply {
        let key = request_key(&params)?.to_owned();
        let _request = self.lock("request", &key).await;
        if let Some(reply) = self.claim(&key, RENAME, &params)? {
            let receipt = reply?;
            let id = receipt["id"]
                .as_str()
                .ok_or_else(|| refusal("session_store_unavailable"))?;
            return self.listed(id, port).map(|row| json!({"session":row}));
        }
        if params.get("title").is_none() {
            return self.save(&key, Err(invalid_title()));
        }
        let Ok(input) = serde_json::from_value::<Rename>(params) else {
            return self.save(&key, Err(refusal("invalid_params")));
        };
        let title = match person_title(&input.title) {
            Ok(title) => title,
            Err(error) => return self.save(&key, Err(error)),
        };
        let computer = port.computer(&self.store)?;
        // The receipt can outlive the session, so it must not contain either title.
        let receipt = encoded_reply(&Ok(json!({"id":input.id})));
        // Deletion can wait for a runner while it holds the session lock. The store
        // checks its deletion marker in the same transaction that changes the title.
        let result = self.publish_change(&input.id, false, || {
            self.store
                .rename_quick_session(&key, &input.id, title, &receipt)
        })?;
        match result {
            RenameResult::Listed(row) => Ok(json!({"session":self.listed_value(&row, &computer)})),
            RenameResult::Deleting => self.save(
                &key,
                Err(ErrorBody::new(
                    "session_delete_waiting",
                    "This chat is being deleted, so it can't get a new name.",
                )),
            ),
            RenameResult::Unknown => self.save(&key, Err(refusal("session_unknown"))),
        }
    }
}

fn person_title(value: &Value) -> Result<Option<&str>, ErrorBody> {
    if value.is_null() {
        return Ok(None);
    }
    let title = value.as_str().ok_or_else(invalid_title)?;
    if title
        .chars()
        .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
    {
        return Err(invalid_title());
    }
    let trimmed = title.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 120 {
        return Err(invalid_title());
    }
    Ok(Some(trimmed))
}

fn invalid_title() -> ErrorBody {
    ErrorBody::new(
        "invalid_params",
        "The name must be one line of 1 to 120 characters.",
    )
    .with_detail(json!({"field":"title"}))
}
