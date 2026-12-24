//! What a session plan's step hooks mean for the code programs of that session.
//!
//! A plan can name modules that check a tool call before it runs, or its result
//! before anybody reads it. The runner asks them for the model's own calls. A
//! program's calls go out through the module that runs the program, the
//! executor, so either the executor asks the same modules, or the program must
//! not get the tools they protect. Otherwise a program could do what a direct
//! call is refused.

use serde_json::{json, Value};

/// An executor lists this once it asks the hooks for a program's tool calls.
pub const CAPABILITY: &str = "program-step-hooks/v1";

/// Why a tool isn't offered to a program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gap {
    /// A check has to pass before the call, and the executor can't ask for it.
    Uncheckable,
    /// A person has to approve the call, and a program can't wait for that.
    Approval,
}

/// What a session can still do with a tool that its programs don't get.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Otherwise {
    /// The model has the tool itself.
    Direct,
    /// Only the Fonso's programs could call it.
    UnusableForFonso,
    /// Only the worker's programs could call it.
    UnusableForWorker,
}

impl Gap {
    pub fn code(self) -> &'static str {
        match self {
            Self::Uncheckable => "step_hook_uncheckable",
            Self::Approval => "step_hook_approval",
        }
    }

    /// What a program reads when it calls the tool all the same.
    pub fn program_message(self, tool: &str, otherwise: Otherwise) -> String {
        let reason = match self {
            Self::Uncheckable => {
                "a module checks this tool before each call, and code programs can't ask it yet"
            }
            Self::Approval => {
                "a module asks you to approve this tool's calls, and code programs can't wait for that"
            }
        };
        let instead = match otherwise {
            Otherwise::Direct => "Call the tool directly.",
            Otherwise::UnusableForFonso => "This Fonso can't use it until then.",
            Otherwise::UnusableForWorker => "This session can't use it until then.",
        };
        format!("{tool} isn't available in programs: {reason}. {instead}")
    }

    /// What a tool's guide says where it would otherwise show how to call the
    /// tool from a program.
    pub fn guide_message(self, tool: &str) -> String {
        let reason = match self {
            Self::Uncheckable => {
                "a module checks it before each call, and code programs can't ask that module yet"
            }
            Self::Approval => {
                "a module asks the person to approve its calls, and code programs can't wait for that"
            }
        };
        format!("{tool} can't be called right now: {reason}.")
    }
}

/// The hooks of one plan that concern a program's tool calls.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProgramStepHooks {
    /// The plan's step-transform items in their order, each with only its
    /// `pre_tool` and `post_tool` subscriptions.
    items: Vec<Value>,
    user_grants: Value,
}

impl ProgramStepHooks {
    /// The error says which part of the plan can't be read. A caller must not
    /// take that for a plan without hooks.
    pub fn read(plan: &Value) -> Result<Self, String> {
        let listed = match &plan["step_transform_items"] {
            Value::Null => return Ok(Self::default()),
            Value::Array(items) => items,
            _ => return Err("the plan's step_transform_items isn't a list".into()),
        };
        let mut items = Vec::new();
        for item in listed {
            let provider = item["provider"]
                .as_str()
                .filter(|provider| !provider.is_empty())
                .ok_or("a step-transform item of the plan names no provider")?;
            let subscriptions = item["subscriptions"]
                .as_array()
                .ok_or_else(|| format!("the plan's hooks of {provider} aren't a list"))?;
            let mut kept = Vec::new();
            for subscription in subscriptions {
                let hook = subscription["hook"]
                    .as_str()
                    .ok_or_else(|| format!("a hook of {provider} in the plan has no name"))?;
                if matches!(hook, "pre_tool" | "post_tool") {
                    kept.push(subscription.clone());
                }
            }
            if !kept.is_empty() {
                let mut item = item.clone();
                item["subscriptions"] = Value::Array(kept);
                items.push(item);
            }
        }
        let user_grants = match &plan["user_grants"] {
            Value::Null => json!([]),
            grants => grants.clone(),
        };
        Ok(Self { items, user_grants })
    }

    /// Why a program doesn't get `tool`, the module's own name for it, or
    /// `None` when it does. `executor_asks` says whether the executor lists
    /// [`CAPABILITY`].
    ///
    /// A hook that is unavailable lets the call through when its subscription
    /// says `pass`, so such a hook takes no tool from a program. An executor
    /// that asks the hooks still has no way to ask a person.
    pub fn gap(&self, tool: &str, executor_asks: bool) -> Option<Gap> {
        let mut covering = self
            .items
            .iter()
            .filter_map(|item| item["subscriptions"].as_array())
            .flatten()
            .filter(|subscription| covers(subscription, tool));
        if executor_asks {
            covering
                .any(|subscription| subscription["phase"] == "approve")
                .then_some(Gap::Approval)
        } else {
            covering
                .any(|subscription| subscription["on_unavailable"] != "pass")
                .then_some(Gap::Uncheckable)
        }
    }

    /// The `step_hooks` member of the answer to a program's start.
    pub fn member(&self, plan_id: &str) -> Option<Value> {
        (!self.items.is_empty()).then(|| {
            json!({
                "plan_id": plan_id,
                "items": self.items,
                "user_grants": self.user_grants,
            })
        })
    }
}

/// A subscription that names no tools covers every tool. One whose list can't
/// be read is taken for such a one, so that it protects too much, not too little.
fn covers(subscription: &Value, tool: &str) -> bool {
    subscription["tools"]
        .as_array()
        .is_none_or(|tools| tools.iter().any(|name| name == tool))
}

/// The modules whose hooks a `step_hooks` member names, in its order.
pub fn hook_modules(step_hooks: &Value) -> impl Iterator<Item = &str> {
    step_hooks["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["provider"].as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hooks(subscriptions: Value) -> ProgramStepHooks {
        ProgramStepHooks::read(&json!({"step_transform_items":[
            {"provider":"kestrel-rules","preset":"head","params":{},"subscriptions":subscriptions}
        ]}))
        .unwrap()
    }

    #[test]
    fn only_tool_hooks_are_kept_and_items_without_one_are_left_out() {
        let before = json!({"hook":"pre_tool","phase":"validate","tools":["bash"],"ops":[],
            "on_unavailable":"refuse","budget_ms":800,"later_field":1});
        let after =
            json!({"hook":"post_tool","ops":["replace"],"on_unavailable":"pass","budget_ms":900});
        let user =
            json!({"hook":"pre_user","ops":["prepend"],"on_unavailable":"pass","budget_ms":500});
        let grants = json!([{"module":"b","hook":"post_tool","tools":["bash"]}]);
        let plan = json!({"user_grants":grants,"step_transform_items":[
            {"provider":"a","preset":"head","params":{},"subscriptions":[user]},
            {"provider":"b","preset":"strict","params":{"level":3},"subscriptions":[user, before, after]},
            {"provider":"c","preset":"head","params":{},"subscriptions":[before]}
        ]});
        let member = ProgramStepHooks::read(&plan)
            .unwrap()
            .member("plan-1")
            .unwrap();
        assert_eq!(
            member,
            json!({"plan_id":"plan-1","user_grants":grants,"items":[
                {"provider":"b","preset":"strict","params":{"level":3},"subscriptions":[before, after]},
                {"provider":"c","preset":"head","params":{},"subscriptions":[before]}
            ]})
        );
        assert_eq!(hook_modules(&member).collect::<Vec<_>>(), ["b", "c"]);

        for plan in [
            json!({}),
            json!({"step_transform_items":[],"user_grants":grants}),
            json!({"step_transform_items":[{"provider":"a","subscriptions":[user]}]}),
        ] {
            let hooks = ProgramStepHooks::read(&plan).unwrap();
            assert_eq!(hooks.member("plan-1"), None);
            assert_eq!(hooks.gap("bash", false), None);
        }
        assert_eq!(
            hooks(json!([before])).member("p").unwrap()["user_grants"],
            json!([])
        );
    }

    #[test]
    fn a_tool_is_left_out_by_policy_without_the_capability_and_by_approval_with_it() {
        use Gap::*;
        let one = |hook: &str, phase: Value, tools: Value, policy: Value| {
            let mut subscription = json!({"hook":hook,"on_unavailable":policy});
            if !phase.is_null() {
                subscription["phase"] = phase;
            }
            if !tools.is_null() {
                subscription["tools"] = tools;
            }
            subscription
        };
        let bash = || json!(["bash"]);
        // Subscriptions, then what `bash` and `read` are missing without the
        // capability and with it.
        for (name, subscriptions, bash_gaps, read_gaps) in [
            (
                "a check that must pass",
                json!([one("pre_tool", json!("validate"), bash(), json!("refuse"))]),
                [Some(Uncheckable), None],
                [None, None],
            ),
            (
                "a check of every tool's result",
                json!([one("post_tool", Value::Null, Value::Null, json!("refuse"))]),
                [Some(Uncheckable), None],
                [Some(Uncheckable), None],
            ),
            (
                "a check that may be missing",
                json!([one("pre_tool", json!("validate"), bash(), json!("pass"))]),
                [None, None],
                [None, None],
            ),
            (
                "an approval that must happen",
                json!([one("pre_tool", json!("approve"), bash(), json!("refuse"))]),
                [Some(Uncheckable), Some(Approval)],
                [None, None],
            ),
            (
                "an approval that may be missing",
                json!([one("pre_tool", json!("approve"), bash(), json!("pass"))]),
                [None, Some(Approval)],
                [None, None],
            ),
            (
                "one that may be missing beside one that must pass",
                json!([
                    one("post_tool", Value::Null, Value::Null, json!("pass")),
                    one("pre_tool", json!("mutate"), bash(), json!("refuse"))
                ]),
                [Some(Uncheckable), None],
                [None, None],
            ),
            (
                "a policy that isn't known here",
                json!([one("pre_tool", json!("validate"), bash(), json!("later"))]),
                [Some(Uncheckable), None],
                [None, None],
            ),
        ] {
            let hooks = hooks(subscriptions);
            let gaps = |tool| [false, true].map(|asks| hooks.gap(tool, asks));
            assert_eq!(gaps("bash"), bash_gaps, "{name}: bash");
            assert_eq!(gaps("read"), read_gaps, "{name}: read");
        }
    }

    #[test]
    fn hooks_that_cannot_be_read_are_not_taken_for_none() {
        for items in [
            json!({"provider":"a"}),
            json!([{"subscriptions":[]}]),
            json!([{"provider":"a"}]),
            json!([{"provider":"a","subscriptions":[{"phase":"validate"}]}]),
        ] {
            let plan = json!({"step_transform_items":items});
            assert!(ProgramStepHooks::read(&plan).is_err(), "{plan}");
        }
    }

    #[test]
    fn a_program_reads_why_the_tool_is_missing_and_what_is_left() {
        use Otherwise::*;
        for (gap, otherwise, expected) in [
            (Gap::Uncheckable, Direct, "bash isn't available in programs: a module checks this tool before each call, and code programs can't ask it yet. Call the tool directly."),
            (Gap::Uncheckable, UnusableForFonso, "bash isn't available in programs: a module checks this tool before each call, and code programs can't ask it yet. This Fonso can't use it until then."),
            (Gap::Approval, Direct, "bash isn't available in programs: a module asks you to approve this tool's calls, and code programs can't wait for that. Call the tool directly."),
            (Gap::Approval, UnusableForWorker, "bash isn't available in programs: a module asks you to approve this tool's calls, and code programs can't wait for that. This session can't use it until then."),
        ] {
            assert_eq!(gap.program_message("bash", otherwise), expected);
        }
    }
}
