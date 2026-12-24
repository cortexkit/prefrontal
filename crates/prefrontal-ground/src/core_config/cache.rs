//! Reads the `cache` settings block.

use cortexkit_role_llm_runner::cache::{self, Cache, Hours, KeepWarm};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    keep_warm: Option<KeepWarm>,
    hours: Option<Hours>,
}

pub fn config_block(value: &Value) -> Result<Option<Cache>, String> {
    if ["keep_warm", "hours"]
        .iter()
        .any(|key| value.get(*key).is_some_and(Value::is_null))
    {
        return Err("cache settings must omit unset fields rather than use null".into());
    }
    let settings: Settings = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
    let mut policy = Cache::new();
    policy.keep_warm = settings.keep_warm;
    if let Some(hours) = &settings.hours {
        let mut scheduled = Cache::new();
        scheduled.keep_warm = Some(KeepWarm::Hours);
        scheduled.hours = Some(hours.clone());
        cache::check(&scheduled).map_err(|e| e.message)?;
        hours
            .tz
            .parse::<chrono_tz::Tz>()
            .map_err(|_| format!("unknown IANA time zone: {}", hours.tz))?;
    }
    // A higher layer can turn warming off while inheriting a dormant window.
    if policy.keep_warm == Some(KeepWarm::Hours) {
        policy.hours = settings.hours;
    }
    cache::check(&policy).map_err(|e| e.message)?;
    Ok(policy.keep_warm.map(|_| policy.clone()))
}
