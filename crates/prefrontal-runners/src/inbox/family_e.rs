//! Group (e) producers on the module side: the catalog entries that render
//! flow owner notices, flow-template expiry notices and late-result notices.
//!
//! Owner notices (health, install receipts, policy notices), expiry notices
//! and late results all render the stored text, so a held notice does not
//! show a stale body. Digests, condition fires and schedules insert plain
//! text notices and need no template.

use serde_json::{Map, Value};

use super::render::RenderMode;

pub const FLOW_OWNER_NOTICE_TEMPLATE: &str = "flow_owner_notice.health.v1";
pub const FLOW_TEMPLATE_EXPIRY_TEMPLATE: &str = "flow_template_expiry.expired.v1";
pub const EXTERNAL_EVENT_TEMPLATE: &str = "external_event.late_result.v1";

/// Render a group (e) template: the stored text, as the legacy digest composed
/// the same payload at dispatch. Without a store (a catalog check) there is
/// nothing else to read.
pub fn render(id: &str, slots: &Map<String, Value>, _mode: RenderMode) -> Option<String> {
    match id {
        FLOW_OWNER_NOTICE_TEMPLATE | FLOW_TEMPLATE_EXPIRY_TEMPLATE | EXTERNAL_EVENT_TEMPLATE => {
            Some(
                slots
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("Flow notice")
                    .to_owned(),
            )
        }
        _ => None,
    }
}
