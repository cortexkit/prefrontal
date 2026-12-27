//! Why an allowed module isn't in the plans although it runs, as far as
//! Prefrontal knows without asking anyone. The Permissions page shows it: a
//! person whose chats go on without the module would see nothing otherwise.
//!
//! The policy knows of a list that can't be read. Everything else is the last
//! outcome of a composition, kept here until a composition with the module's
//! hooks, or the module's next process, makes it untrue.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Mutex, OnceLock},
    time::Instant,
};

use prefrontal_core::causes::phrases::{self as p, Names, Text, Thing};

use super::policy::{HookPolicy, Presence};
use crate::fetch_plan::required::UnservedReason;

#[derive(Clone, Copy)]
struct Seen {
    reason: UnservedReason,
    at: Instant,
}
prefrontal_core::held_bytes!(none: Seen);

/// The last outcomes for one module.
#[derive(Default)]
struct Outcomes {
    /// The module itself didn't answer as it should, whichever runner it was
    /// asked for.
    module: Option<Seen>,
    /// By the runner's module id. One runner can lack something that another
    /// has, so a good plan for one says nothing about the other.
    runners: BTreeMap<String, Seen>,
}
prefrontal_core::held_bytes!(Outcomes { module, runners });

fn outcomes() -> &'static Mutex<HashMap<String, Outcomes>> {
    static OUTCOMES: OnceLock<Mutex<HashMap<String, Outcomes>>> = OnceLock::new();
    prefrontal_core::held_memory::once("plan.module_hook_problems", &OUTCOMES)
}

/// Remember how a composition for `runner` ended for `module`: with its hooks,
/// or why without them.
pub(in crate::fetch_plan) fn note(
    policy: &HookPolicy,
    module: &str,
    runner: &str,
    outcome: Result<(), UnservedReason>,
) {
    use UnservedReason as Reason;

    // A module that is still starting can't answer yet.
    if !policy.running().any(|running| running == module) {
        return;
    }
    let mut all = outcomes().lock().expect("module problems poisoned");
    let known = all.entry(module.to_owned()).or_default();
    let seen = |reason| Seen {
        reason,
        at: Instant::now(),
    };
    match outcome {
        Ok(()) => {
            known.module = None;
            known.runners.remove(runner);
        }
        Err(
            reason @ (Reason::NotAnswering | Reason::AnswerUnusable | Reason::DeclarationRefused),
        ) => {
            known.module = Some(seen(reason));
        }
        // The module wasn't asked.
        Err(reason @ Reason::RunnerHasNoHooks) => {
            known.runners.insert(runner.to_owned(), seen(reason));
        }
        Err(reason @ (Reason::RunnerLacksGroup | Reason::HookNotRun)) => {
            known.module = None;
            known.runners.insert(runner.to_owned(), seen(reason));
        }
        // It answered, so only what is known of the runner can still be wrong.
        Err(
            Reason::NothingDeclared
            | Reason::DeclaresLess
            | Reason::NotInstalled
            | Reason::WaitingForPermission
            | Reason::NotAllowed,
        ) => known.module = None,
    }
    if known.module.is_none() && known.runners.is_empty() {
        all.remove(module);
    }
}

/// Forget what was seen of `module`. Its next process may be another version.
pub fn forget(module: &str) {
    let mut all = outcomes().lock().expect("module problems poisoned");
    all.remove(module);
}

/// Forget the modules that `policy` doesn't allow. `installed` are all modules
/// of this computer, when the service's list was complete; a runner that isn't
/// among them is forgotten too.
pub fn forget_others(policy: &HookPolicy, installed: Option<&BTreeSet<String>>) {
    let mut all = outcomes().lock().expect("module problems poisoned");
    all.retain(|module, known| {
        if let Some(installed) = installed {
            known.runners.retain(|runner, _| installed.contains(runner));
        }
        policy.allows(module) && (known.module.is_some() || !known.runners.is_empty())
    });
}

/// What keeps an allowed module out of plans.
#[derive(Debug, Clone, PartialEq)]
pub struct Problem {
    pub reason: UnservedReason,
    /// What the person reads.
    pub text: String,
    /// The same for an app that speaks another language.
    pub words: Option<Text>,
}

/// What is known to be wrong with `module`. `None` when it isn't running: then
/// there is nothing to say about how it works.
pub fn known(policy: &HookPolicy, module: &str) -> Option<Problem> {
    let (_, foreign) = policy.foreign().find(|(id, _)| *id == module)?;
    if foreign.presence != Presence::Running {
        return None;
    }
    let (reason, runners) = if policy.is_unreadable(module) {
        (UnservedReason::AnswerUnusable, Vec::new())
    } else if policy.allows(module) {
        last(module)?
    } else {
        return None;
    };
    Some(problem(
        reason,
        module,
        &runners,
        foreign.may_hold_up_chats(),
    ))
}

/// What the person reads about `module`, and what it means for the chats.
pub fn problem(
    reason: UnservedReason,
    module: &str,
    runners: &[String],
    holds_up_chats: bool,
) -> Problem {
    let (why, why_words) = sentence(reason, module, runners);
    let (then, then_words) = if holds_up_chats {
        ("New chats wait until that changes, or until you turn the module off or revoke its permission on the Permissions page. Chats that already run go on as they are.", p::module_chats_wait())
    } else {
        (
            "Your chats go on without this module.",
            p::module_chats_go_on(),
        )
    };
    let words = why_words
        .map(|why| Text::joined("sentences", vec![why, then_words]))
        .filter(|words| words.check().is_ok());
    Problem {
        reason,
        text: format!("{why} {then}"),
        words,
    }
}

/// The newest outcome, and the runners that had the same one.
fn last(module: &str) -> Option<(UnservedReason, Vec<String>)> {
    let all = outcomes().lock().expect("module problems poisoned");
    let known = all.get(module)?;
    let newest = known.module.iter().chain(known.runners.values());
    let reason = newest.max_by_key(|seen| seen.at)?.reason;
    let runners = known.runners.iter();
    let same = runners.filter(|(_, seen)| seen.reason == reason);
    Some((
        reason,
        same.map(|(runner, _)| runner_name(runner)).collect(),
    ))
}

const MODEL_RUNNER: &str = "Model Runner";
const THIRD_PARTY_HARNESSES: &str = "Third-Party Harnesses";

/// The name a person knows a runner by, or its module id.
fn runner_name(module_id: &str) -> String {
    match module_id {
        "broca" => MODEL_RUNNER,
        "thalamus-harness" => THIRD_PARTY_HARNESSES,
        other => other,
    }
    .to_owned()
}

/// What the person reads, and the same as a phrase. No phrase when a program that only
/// we can name takes part.
fn sentence(reason: UnservedReason, module: &str, runners: &[String]) -> (String, Option<Text>) {
    let thing = Thing::new(module, module);
    let module = thing.name();
    let known = match runners {
        [one] if one == MODEL_RUNNER => Some("broca"),
        [one] if one == THIRD_PARTY_HARNESSES => Some("thalamus"),
        [one, two] if one == MODEL_RUNNER && two == THIRD_PARTY_HARNESSES => Some("both"),
        _ => None,
    };
    let names = p::forms::names(&Names::new(runners, runners.len()));
    let (newer, them) = match runners {
        [_] => ("a newer version", names.as_str()),
        _ => ("newer versions", "both"),
    };
    let by_programs = |phrase: fn(&Thing, &str) -> Text| known.map(|known| phrase(&thing, known));
    match reason {
        UnservedReason::AnswerUnusable => (format!("The module {module} runs, but its description of what it does in chats is faulty. Another version of the module can change that."), Some(p::module_answer_faulty(&thing))),
        UnservedReason::DeclarationRefused => (format!("The module {module} runs, but refused to say what it does in chats."), Some(p::module_refused_to_say(&thing))),
        UnservedReason::RunnerLacksGroup => (
            format!(
                "The module {module} needs something that {names} can’t do. {} of {them} or of the module can change that.",
                if runners.len() == 1 { "A newer version" } else { "Newer versions" },
            ),
            by_programs(p::module_needs_newer),
        ),
        UnservedReason::HookNotRun => (format!("What the module {module} does in chats needs {newer} of {names}."), by_programs(p::module_program_too_old)),
        UnservedReason::RunnerHasNoHooks => (format!("{names} can’t work with modules like {module}. An update of {them} can change that."), by_programs(p::module_not_supported)),
        _ => (format!("The module {module} runs, but didn’t answer when a chat last asked what it does."), Some(p::module_not_answering(&thing))),
    }
}
