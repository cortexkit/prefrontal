use super::*;
use crate::fetch_plan::head_selection::HeadSelection;
use crate::fetch_plan::head_tool_groups as groups;
use prefrontal_core_store::runner_head_typed::RouteProjection;

fn modules() -> Vec<Value> {
    let tools: Vec<_> = crate::codemode_head::program_tools()
        .chain(["say"])
        .map(|name| {
            let mode = if name == "say" { "classic" } else { "codemode" };
            json!({"name":name,"modes":[mode]})
        })
        .collect();
    vec![
        json!({"module_id":PREFRONTAL_MODULE_ID,"capabilities":{"provides":["call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":tools}]}),
        json!({"module_id":"cerebellum","capabilities":{"provides":["call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":[{"name":"browser_use","modes":["codemode"]}]}]}),
    ]
}

fn plan(direct_tools: &[&str]) -> Value {
    let tools: Vec<_> = direct_tools
        .iter()
        .map(|name| json!({"name":name}))
        .collect();
    json!({
        "tool_items":[{"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"}],
        "system_text_items":[{"provider":PREFRONTAL_MODULE_ID,"params":{"head_selection":{
            "version":1,"capabilities":{"browser.use/v1":{
                "delivery":"pinned","provider":"cerebellum","tools":["browser_use"]
            }},"providers":{"cerebellum":{"params":{"direct":["browser_use"]}}}
        }}}],
        "composition":{"providers":[{"provider":PREFRONTAL_MODULE_ID,"tools":tools}]}
    })
}

fn route_names(plan: &Value, routes: &PlanRoutes) -> Vec<String> {
    let selection = HeadSelection::from_plan(plan).unwrap().unwrap();
    catalog_with_head_plan(&modules(), Some(&selection), Some(plan), routes)
        .unwrap()
        .into_iter()
        .map(|route| route.tool)
        .collect()
}

fn project(groups: &[&str], unticked: &[&str]) -> PlanRoutes {
    PlanRoutes::from_projection(Some(RouteProjection {
        selected_groups: groups.iter().map(|tag| (*tag).into()).collect(),
        unticked_tools: unticked.iter().map(|name| (*name).into()).collect(),
        head_program_tools: groups.contains(&groups::HEAD_PROGRAM_TOOLS),
        protected: false,
    }))
}

#[test]
fn projected_groups_and_unticks_apply_even_when_the_legacy_plan_would_admit_a_tool() {
    use groups::{ASK, BOARD, HEAD_PROGRAM_TOOLS as PROGRAM, INBOX, MEETINGS, ROOMS};
    let plan = plan(&[
        "ask", "board", "inbox", "meeting", "notify", "room", "say", "work",
    ]);
    for (tags, unticked, expected) in [
        (&[ASK, PROGRAM][..], &[][..], &["ask", "browser_use"][..]),
        (&[PROGRAM][..], &[][..], &["browser_use"][..]),
        (&[INBOX][..], &[][..], &["browser_use", "inbox"][..]),
        (
            &[INBOX, PROGRAM][..],
            &[][..],
            &["browser_use", "inbox"][..],
        ),
        (&[BOARD][..], &[][..], &["browser_use"][..]),
        (
            &[BOARD, PROGRAM][..],
            &[][..],
            &["board", "browser_use"][..],
        ),
        (
            &[ROOMS, PROGRAM][..],
            &[][..],
            &["browser_use", "room", "room_wait"][..],
        ),
        (
            &[ROOMS, MEETINGS, PROGRAM][..],
            &["meeting"][..],
            &["browser_use", "meeting_wait", "room", "room_wait"][..],
        ),
    ] {
        assert_eq!(
            route_names(&plan, &project(tags, unticked)),
            expected,
            "{tags:?}"
        );
    }
}

#[test]
fn projected_notify_follows_the_served_message_tool_without_changing_other_routes() {
    use groups::{BOARD, HEAD_PROGRAM_TOOLS as PROGRAM, NOTIFY, SAY};
    let say = plan(&["board", "say"]);
    let notify = plan(&["board", "notify"]);
    for (routes, expect_notify) in [
        (project(&[BOARD, PROGRAM, NOTIFY, SAY], &[]), true),
        (project(&[BOARD, PROGRAM, SAY], &[]), false),
        (project(&[BOARD, PROGRAM, NOTIFY, SAY], &["notify"]), false),
    ] {
        let unchanged = ["board", "browser_use"];
        let expected = unchanged
            .into_iter()
            .chain(expect_notify.then_some("notify"))
            .collect::<Vec<_>>();
        assert_eq!(route_names(&say, &routes), unchanged);
        assert_eq!(route_names(&notify, &routes), expected);
    }
}

#[test]
fn missing_marked_projection_fails_closed_but_legacy_and_protected_keep_admission() {
    let modules = modules();
    assert!(catalog(&modules)
        .unwrap()
        .iter()
        .any(|route| route.tool == "ask"));
    let plan = plan(&["ask", "notify"]);
    for routes in [
        PlanRoutes::Unmarked,
        PlanRoutes::Legacy,
        PlanRoutes::Protected(None),
    ] {
        assert_eq!(
            route_names(&plan, &routes),
            ["ask", "browser_use", "notify"]
        );
    }
    assert_eq!(
        route_names(&plan, &PlanRoutes::Projected(None)),
        ["browser_use"]
    );
}
