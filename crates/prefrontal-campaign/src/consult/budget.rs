//! Quote retained selection capacities; old seats are quoted individually.
use cortexkit_role_routing::budget::{quote, BudgetSeat};
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_core::consult::PackageCeiling;

pub fn seat(route: &str, context: Option<u64>, output: Option<u64>) -> PackageCeiling {
    let quote = quote(
        &[BudgetSeat::new(
            "seat",
            route,
            context.unwrap_or(0),
            output.unwrap_or(0),
        )],
        None,
    )
    .expect("one seat");
    PackageCeiling {
        tokens: quote.package.tokens as usize,
        route_key: route.into(),
        context_window: quote.package.context_window,
        context_window_known: quote.package.context_window_known,
    }
}

pub fn member(member: &PanelMember) -> PackageCeiling {
    if let Ok(answer) = serde_json::from_value::<cortexkit_role_routing::select::SelectAnswer>(
        member.prompt_params["routing_answer"].clone(),
    ) {
        let quote =
            quote(&[BudgetSeat::from_select_answer(&answer)], None).expect("one retained seat");
        PackageCeiling {
            tokens: quote.package.tokens as usize,
            route_key: member.route_key.clone(),
            context_window: quote.package.context_window,
            context_window_known: quote.package.context_window_known,
        }
    } else {
        seat(
            &member.route_key,
            member.context_window,
            member.max_output_tokens,
        )
    }
}
