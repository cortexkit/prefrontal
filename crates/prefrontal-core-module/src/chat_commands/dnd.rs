use chrono::{DateTime, Local, TimeZone};
use cortexkit_role_user_commands as wire;
use prefrontal_core_module::{inbox::phone, manager_runtime::ManagerRuntime};
use prefrontal_core_store::{
    inbox::{DndLayerKey, MoveHoldOwner},
    AlfonsoCoreStore,
};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use super::{store_error, unavailable, words, NOT_APPLIED, OUTCOME_UNKNOWN};

const ONE_HOUR: &str = "one_hour";
const MORNING: &str = "morning";
const UNTIL_OFF: &str = "until_off";
const OFF: &str = "off";
const HOUR_MS: i64 = 60 * 60 * 1000;
const DISPLAY_STEP_MS: i64 = 5 * 60 * 1000;

pub(super) fn argument() -> wire::Arg {
    let mut arg = wire::Arg::new("until", wire::ArgKind::Choice, words::UNTIL);
    arg.default = Some(json!(UNTIL_OFF));
    arg.options = Some(
        [
            (ONE_HOUR, words::ONE_HOUR),
            (MORNING, words::MORNING),
            (UNTIL_OFF, words::UNTIL_OFF),
            (OFF, words::OFF),
        ]
        .into_iter()
        .map(|(value, label)| wire::ChoiceOption::new(value, label))
        .collect(),
    );
    arg
}

pub(super) enum Change {
    Set(Option<i64>),
    Clear,
}

pub(super) fn preview(
    store: &AlfonsoCoreStore,
    head: &str,
    args: &Map<String, Value>,
    now: i64,
) -> Result<(Change, wire::Preview, Value), ErrorBody> {
    let key = DndLayerKey::UserAgent(head.to_owned());
    let layer = store
        .inbox_dnd_layers_for(head)
        .map_err(store_error)?
        .into_iter()
        .find(|layer| layer.key == key);
    let (change, effect, next_morning) = match args["until"].as_str() {
        Some(ONE_HOUR) => (Change::Set(Some(now + HOUR_MS)), words::DND_HOUR, None),
        Some(MORNING) => {
            let now = Local
                .timestamp_millis_opt(now)
                .single()
                .ok_or_else(unavailable)?;
            let morning = morning_after(now).ok_or_else(unavailable)?;
            (
                Change::Set(Some(morning)),
                words::DND_MORNING,
                Some(morning),
            )
        }
        Some(UNTIL_OFF) => (Change::Set(None), words::DND_UNTIL_OFF, None),
        Some(OFF) => (Change::Clear, words::DND_OFF, None),
        _ => unreachable!("until was validated against its declaration"),
    };
    let reason = match (&change, &layer) {
        (Change::Clear, None) => Some("already_off"),
        (Change::Set(None), Some(layer)) if layer.until_ms.is_none() => Some("already_on"),
        _ => None,
    };
    let mut preview = wire::Preview::new("pending", reason.is_none());
    preview.reason = reason.map(str::to_owned);
    preview.effect = Some(effect.into());
    if let Some(until) = layer.as_ref().and_then(|layer| layer.until_ms) {
        // A rounded fact stays confirmable across an app round trip, while the
        // version still covers both the rendered duration and the exact expiry.
        let remaining = until.saturating_sub(now).max(0);
        let displayed =
            remaining.saturating_add(DISPLAY_STEP_MS - 1) / DISPLAY_STEP_MS * DISPLAY_STEP_MS;
        let mut fact = wire::FactValue::number(displayed as f64);
        fact.unit = Some("duration".into());
        fact.approx = Some(true);
        preview.facts = Some(vec![wire::Fact::new(words::DND_REMAINING, fact)]);
    }
    Ok((change, preview, json!([layer, next_morning])))
}

// Quiet hours use the computer's active local time zone. Resolve 08:00 as
// local wall time, not by adding 24 hours to a UTC timestamp.
pub(super) fn morning_after<Tz: TimeZone>(now: DateTime<Tz>) -> Option<i64> {
    let mut day = now.date_naive();
    let zone = now.timezone();
    for _ in 0..3 {
        let morning = day.and_hms_opt(8, 0, 0)?;
        let options = zone.from_local_datetime(&morning);
        let first = options.clone().earliest();
        let last = options.latest();
        if let Some(time) = first.into_iter().chain(last).find(|time| time > &now) {
            return Some(time.timestamp_millis());
        }
        day = day.succ_opt()?;
    }
    None
}

pub(super) async fn apply(manager: &ManagerRuntime, head: &str, change: Change) -> wire::RunReply {
    let mut params = json!({"scope":{"kind":"agent","agent_id":head}});
    let method = match change {
        Change::Set(until) => {
            if let Some(until) = until {
                params["until_ms"] = json!(until);
            }
            phone::OP_SET
        }
        Change::Clear => phone::OP_CLEAR,
    };
    let result = manager
        .dispatch_operator_dnd(method, params, true, Some(MoveHoldOwner::Person))
        .await;
    wire::RunReply::new(match result {
        Ok(_) => wire::outcomes::APPLIED,
        Err(error)
            if matches!(
                error.code,
                "unknown_head" | "invalid_request" | "until_not_in_future"
            ) =>
        {
            NOT_APPLIED
        }
        Err(_) => OUTCOME_UNKNOWN,
    })
}
