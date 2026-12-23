//! Core's persisted panel budget shape, backed by the routing contract's quote.

use cortexkit_role_routing::budget::{quote, BudgetSeat};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The historical core storage shape, independent of the contract's wire shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PackageCeiling {
    pub tokens: usize,
    pub route_key: String,
    pub context_window: u64,
    pub context_window_known: bool,
}

impl PackageCeiling {
    pub fn describe(&self) -> String {
        if self.context_window_known {
            format!(
                "{} tokens, set by {} (context window {} tokens)",
                self.tokens, self.route_key, self.context_window
            )
        } else {
            format!(
                "{} tokens, set by {} (no catalog context window; assumed {} tokens)",
                self.tokens, self.route_key, self.context_window
            )
        }
    }
}

pub fn seat_package_ceiling(
    route_key: &str,
    context_window: Option<u64>,
    max_output_tokens: Option<u64>,
) -> PackageCeiling {
    let quoted = quote(
        &[BudgetSeat::new(
            "seat",
            route_key,
            context_window.unwrap_or(0),
            max_output_tokens.unwrap_or(0),
        )],
        None,
    )
    .expect("one seat");
    PackageCeiling {
        tokens: usize::try_from(quoted.package.tokens).unwrap_or(usize::MAX),
        route_key: route_key.into(),
        context_window: quoted.package.context_window,
        context_window_known: quoted.package.context_window_known,
    }
}

pub fn roster_package_ceiling<'a>(
    seats: impl IntoIterator<Item = (&'a str, Option<u64>, Option<u64>)>,
) -> Option<PackageCeiling> {
    // Quote individually: historical panel rows may contain more than the
    // contract's sixteen-decision request limit and repeat a route across rounds.
    seats
        .into_iter()
        .map(|(route, context, output)| seat_package_ceiling(route, context, output))
        .min_by(|left, right| {
            left.tokens
                .cmp(&right.tokens)
                .then_with(|| left.route_key.cmp(&right.route_key))
        })
}

pub fn panel_rows_package_ceiling<'a>(
    panel_rows: impl IntoIterator<Item = &'a str>,
) -> Option<PackageCeiling> {
    let members = panel_rows
        .into_iter()
        .filter_map(|raw| serde_json::from_str::<Vec<Value>>(raw).ok())
        .flatten()
        .filter(|member| !member.is_null())
        .collect::<Vec<_>>();
    roster_package_ceiling(members.iter().filter_map(|member| {
        Some((
            member.get("routeKey")?.as_str()?,
            member.get("contextWindow").and_then(Value::as_u64),
            member.get("maxOutputTokens").and_then(Value::as_u64),
        ))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_ceiling_keeps_the_persisted_camel_case_shape() {
        let raw = r#"{"tokens":226000,"routeKey":"a/m","contextWindow":500000,"contextWindowKnown":true}"#;
        let value: PackageCeiling = serde_json::from_str(raw).unwrap();
        assert_eq!(serde_json::to_string(&value).unwrap(), raw);
        assert_eq!(
            seat_package_ceiling("a/m", Some(500_000), Some(32_000)),
            value
        );
    }

    #[test]
    fn package_limits_follow_the_contract_quote() {
        assert_eq!(
            seat_package_ceiling("a/m", Some(500_000), Some(500_000)).tokens,
            226_000
        );
        assert_eq!(seat_package_ceiling("a/m", None, None).tokens, 40_000);
    }

    #[test]
    fn stored_panel_rows_keep_replaced_seats_and_route_tie_breaking() {
        let rows = [
            r#"[{"routeKey":"z/m","contextWindow":500000,"maxOutputTokens":32000},null]"#,
            r#"[{"routeKey":"b/m","contextWindow":128000,"maxOutputTokens":32000},{"routeKey":"a/m","contextWindow":128000,"maxOutputTokens":32000}]"#,
        ];
        let ceiling = panel_rows_package_ceiling(rows).unwrap();
        assert_eq!(ceiling.route_key, "a/m");
        assert_eq!(ceiling.tokens, 40_000);
        assert_eq!(roster_package_ceiling(std::iter::empty()), None);
    }
}

#[cfg(test)]
mod wire_compatibility_tests {
    use super::*;

    #[test]
    fn retained_package_quote_keeps_prechange_camel_case_shape() {
        let ceiling = seat_package_ceiling("provider/model", Some(200_000), Some(128_000));
        assert_eq!(
            serde_json::to_string(&ceiling).unwrap(),
            r#"{"tokens":60000,"routeKey":"provider/model","contextWindow":200000,"contextWindowKnown":true}"#
        );
        let panel = r#"[null,{"routeKey":"provider/model","contextWindow":200000,"maxOutputTokens":128000}]"#;
        assert_eq!(panel_rows_package_ceiling([panel]), Some(ceiling));
    }
}
