use serde_json::Value;

// Core's RecordedSend.request payload retains the cache shape Broca reads.
// Map only the historical shapes Core writes, on the non-Broca wire copy and
// only for runners declaring cache_policy. Do not rewrite stored send payloads
// or the cache fields sent to Broca.
pub fn project(request: &mut Value) -> Result<(), String> {
    for pointer in ["/cache", "/plan/cache"] {
        let Some(cache) = request.pointer_mut(pointer) else {
            continue;
        };
        let Some(object) = cache.as_object() else {
            return Err(format!("{pointer} must be an object"));
        };
        let disabled = object.len() == 1 && object.get("mode").is_some_and(|v| v == "none");
        let field_shape = match (
            object.contains_key("key"),
            object.contains_key("role"),
            object.get("ttl").and_then(Value::as_str),
        ) {
            (false, _, Some("1h" | "5m"))
            | (true, false, Some("1h"))
            | (true, true, Some("5m")) => true,
            (true, false, None) => object.len() == 1,
            _ => false,
        };
        let internal = field_shape
            && object
                .keys()
                .all(|key| matches!(key.as_str(), "key" | "role" | "ttl"))
            && object
                .get("key")
                .is_none_or(|v| v.as_str().is_some_and(|s| !s.is_empty()))
            && object.get("role").is_none_or(|v| v == "primary");
        if disabled || internal {
            *cache = serde_json::to_value(super::with_legacy_ttl(
                cortexkit_role_llm_runner::cache::Cache::new(),
                Some(cache),
            ))
            .expect("cache policy serializes");
        } else {
            if object
                .keys()
                .any(|key| matches!(key.as_str(), "mode" | "key" | "role"))
            {
                return Err(format!("{pointer}: unsupported internal cache shape"));
            }
            serde_json::from_value::<cortexkit_role_llm_runner::cache::Cache>(cache.clone())
                .map_err(|error| format!("{pointer}: {error}"))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn internal_cache_shapes_map_idempotently_without_changing_send_identity() {
        for (internal, expected) in [
            (
                json!({"mode":"none"}),
                json!({"ttl":"none","keep_warm":"off"}),
            ),
            (json!({"role":"primary","ttl":"5m"}), json!({"ttl":"short"})),
            (json!({"role":"primary","ttl":"1h"}), json!({"ttl":"long"})),
            (
                json!({"key":"prefix","role":"primary","ttl":"5m"}),
                json!({"ttl":"short"}),
            ),
            (json!({"key":"prefix","ttl":"1h"}), json!({"ttl":"long"})),
            (json!({"ttl":"1h"}), json!({"ttl":"long"})),
            (json!({"key":"prefix"}), json!({})),
        ] {
            let mut request =
                json!({"send_id":"frozen", "conversation_key":"admitted", "cache":internal});
            project(&mut request).unwrap();
            assert_eq!(
                request,
                json!({"send_id":"frozen", "conversation_key":"admitted", "cache":expected})
            );
            let first = request.clone();
            project(&mut request).unwrap();
            assert_eq!(request, first);
        }
    }

    #[test]
    fn unknown_cache_shapes_stay_errors() {
        for internal in [
            json!({"ttl":"2h"}),
            json!({"role":"secondary","ttl":"1h"}),
            json!({"key":42,"ttl":"1h"}),
            json!({"key":"prefix","ttl":"1h","tail":"unknown"}),
            json!({"mode":"none","extra":true}),
            json!({"key":"prefix","role":"primary","ttl":"1h"}),
            json!({"key":"prefix","ttl":"5m"}),
        ] {
            let mut request = json!({"cache":internal});
            let original = request.clone();
            assert!(project(&mut request).is_err(), "{original}");
            assert_eq!(request, original);
        }
    }
}
