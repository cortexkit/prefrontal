//! What a person and a Fonso read when a spending limit holds paid work back.

use cortexkit_role_budget::{Period, Scope, SpendLimit};

pub(super) struct Words {
    pub title: &'static str,
    /// For the person.
    pub person: String,
    /// For the Fonso whose work was refused.
    pub refused: String,
    /// For the Fonso whose work waits for an approval card.
    pub pending: String,
}

/// The budget owner refuses a request whose highest possible price doesn't fit, so a
/// limit can hold work back with money left. `spent_nanos` counts that price for work
/// that still runs, which is why it can be above what the person sees as spent.
pub(super) fn words(limit: &SpendLimit, owner_name: Option<&str>, resets: &str) -> Words {
    const SIGN_INS: &str = "Work on subscription sign-ins goes on as before. Don't retry refused \
                            paid work in a loop; tell the person if the work matters.";
    const RAISE: &str = "You can raise the limit in the spend limit settings.";
    let name = limit_name(limit, owner_name);
    let amount = dollars(limit.limit_nanos);
    let used = format!(
        "{} is used or held for running work",
        dollars(limit.spent_nanos)
    );
    let left = limit.limit_nanos.saturating_sub(limit.spent_nanos);
    if left < CENT {
        return Words {
            title: "Spend limit used up",
            person: format!(
                "Your {name} of {amount} is used up ({used}). Paid work is refused until it resets \
                 at {resets}. {RAISE}"
            ),
            refused: format!(
                "The {name} of {amount} is used up ({used}). Paid model calls, searches and media \
                 work are refused until it resets at {resets}, or until the person raises it. \
                 {SIGN_INS}"
            ),
            pending: format!(
                "The {name} of {amount} is used up ({used}). Paid work waits while an approval card \
                 asks the person. It continues on its own if they allow it, or when there is room \
                 again; the limit resets at {resets}."
            ),
        };
    }
    let left = dollars(left);
    Words {
        title: "Not enough left under a spend limit",
        person: format!(
            "The next step could cost more than your {name} of {amount} has left ({left}; {used}). \
             It goes on by itself when there is room: after other work has finished, after you \
             raise the limit, or when it resets at {resets}."
        ),
        refused: format!(
            "Paid work was refused, because it could cost more than the {name} of {amount} has left \
             ({left}; {used}). Cheaper paid work may still go through. The limit resets at {resets}, \
             and the person can raise it before. {SIGN_INS}"
        ),
        pending: format!(
            "Paid work waits while an approval card asks the person, because it could cost more than \
             the {name} of {amount} has left ({left}; {used}). It continues on its own if they allow it, \
             or when there is room again; the limit resets at {resets}."
        ),
    }
}

/// Names a limit the way the person set it, e.g. "daily overall spend limit".
fn limit_name(limit: &SpendLimit, owner_name: Option<&str>) -> String {
    let period = match &limit.period {
        Period::Day => "daily".to_owned(),
        Period::Month => "monthly".to_owned(),
        other => other.as_str().to_owned(),
    };
    let what = match &limit.scope {
        Scope::Overall => return format!("{period} overall spend limit"),
        Scope::Alfonso => "Fonso",
        Scope::Project => "project",
        Scope::SignIn => "sign-in",
        other => return format!("{period} {} spend limit", other.as_str()),
    };
    match owner_name.or(limit.id.as_deref()) {
        Some(name) => format!("{period} spend limit for {what} {name}"),
        None => format!("{period} spend limit for a {what}"),
    }
}

const CENT: u64 = 10_000_000;

/// Whole cents, rounded down.
fn dollars(nanos: u64) -> String {
    let cents = nanos / CENT;
    format!("${}.{:02}", cents / 100, cents % 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit(spent_nanos: u64) -> SpendLimit {
        SpendLimit::new(Scope::Overall, Period::Day, 5_000_000_000, spent_nanos, 1)
    }

    #[test]
    fn a_limit_with_money_left_never_says_that_it_is_used_up() {
        let some = words(&limit(3_899_999_999), None, "midnight");
        assert_eq!(some.title, "Not enough left under a spend limit");
        assert_eq!(
            some.person,
            "The next step could cost more than your daily overall spend limit of $5.00 has left \
             ($1.10; $3.89 is used or held for running work). It goes on by itself when there is \
             room: after other work has finished, after you raise the limit, or when it resets at \
             midnight."
        );
        for text in [&some.person, &some.refused, &some.pending] {
            assert!(!text.contains("used up"), "{text}");
        }
        // Less than a cent would read as "$0.00 left".
        for spent in [4_990_000_001, 5_000_000_000, 6_000_000_000] {
            let none = words(&limit(spent), None, "midnight");
            assert_eq!(none.title, "Spend limit used up");
            for text in [&none.person, &none.refused, &none.pending] {
                assert!(text.contains("is used up"), "{text}");
            }
        }
    }

    #[test]
    fn alfonso_scope_keeps_wire_value_and_names_fonso_in_notice() {
        let limit: SpendLimit = serde_json::from_value(serde_json::json!({
            "scope": "alfonso",
            "id": "agent-1",
            "period": "day",
            "limit_nanos": 10000000000_u64,
            "spent_nanos": 9000000000_u64,
            "resets_at_ms": 1767312000000_i64
        }))
        .unwrap();
        assert_eq!(limit.scope.as_str(), "alfonso");
        assert_eq!(
            limit_name(&limit, None),
            "daily spend limit for Fonso agent-1"
        );
    }

    #[test]
    fn a_limit_is_named_after_its_owner_and_only_then_by_its_id() {
        let of =
            |scope: Scope| SpendLimit::new(scope, Period::Month, 1, 0, 1).with_id("agent_00ff");
        assert_eq!(
            limit_name(&of(Scope::Alfonso), Some("Mara")),
            "monthly spend limit for Fonso Mara"
        );
        assert_eq!(
            limit_name(&of(Scope::Project), None),
            "monthly spend limit for project agent_00ff"
        );
    }
}
