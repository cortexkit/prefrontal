use super::*;

/// What a Fonso's notice about its newest chat says.
pub const NEWEST_CHAT_STATES: &[&str] =
    &["goes_on", "not_yet", "not_found", "not_known", "newer_gone"];

phrases! {
    allow() => "button",
        "Yes to the module.",
        [];

    allow_module(module: &Thing, on: &Thing) => "title",
        "The question whether a module that somebody else made may look into the person's chats.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::thing("on", "computer") => Some(on.value())
        ];

    allow_module_more(module: &Thing, on: &Thing) => "title",
        "The same question when the module already has a yes and now wants to do more.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::thing("on", "computer") => Some(on.value())
        ];

    change_given_up(fonso: &Thing, from: &Thing) => "title",
        "The change of a Fonso to another program was given up before anything moved. One of the `change_…` texts stands below and says why.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("from", "program") => Some(from.value())
        ];

    change_not_possible(why: &str, from: &Thing, to: &Thing) => "sentence",
        "Why the change couldn't begin or go on. Nothing moved.",
        [
            Spec::choice("why", &["unknown_chat", "memory_moving", "memory_moved", "busy", "needs_an_answer", "memory_behind", "summaries_off", "other_change_open", "no_cut", "no_history", "memory_not_ready", "memory_refused", "older_messages_differ", "older_messages_not_saved", "older_messages_not_read", "not_enough_space", "memory_left_behind", "spending_limit", "other"]) => Some(Value::choice(why)),
            Spec::thing("from", "program") => Some(from.value()),
            Spec::thing("to", "program") => Some(to.value())
        ];

    change_part_failed(module: &Thing, how: &str, to: &Thing) => "sentence",
        "A part of CortexKit refused a step, gave no answer for ten minutes, or gave one that this version can't read.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::choice("how", &["refused", "silent", "not_understood"]) => Some(Value::choice(how)),
            Spec::thing("to", "program") => Some(to.value())
        ];

    change_stalled(step: &str, to: &Thing) => "sentence",
        "A step before the move made no progress for an hour.",
        [
            Spec::choice("step", &["summary", "check", "saving"]) => Some(Value::choice(step)),
            Spec::thing("to", "program") => Some(to.value())
        ];

    change_stuck(fonso: &Thing, to: &Thing) => "title",
        "The change of a Fonso to another program stopped halfway. The Fonso gets no messages until the person tries again and the change is finished.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "program") => Some(to.value())
        ];

    change_stuck_more(fonso: &Thing) => "sentence",
        "The text below the title of `change_stuck`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    change_turn_paused(why: &str) => "sentence",
        "The Fonso's answer is paused, and a change can only begin after an answer.",
        [
            Spec::choice("why", &["limit", "spending", "sign_in", "other"]) => Some(Value::choice(why))
        ];

    change_turn_too_long(to: &Thing) => "sentence",
        "The Fonso was still answering after 15 minutes.",
        [
            Spec::thing("to", "program") => Some(to.value())
        ];

    change_waits(fonso: &Thing, to: &Thing) => "title",
        "The last step of a change waits for the new program and goes on by itself.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "program") => Some(to.value())
        ];

    change_waits_more(to: &Thing) => "sentence",
        "The text below the title of `change_waits`.",
        [
            Spec::thing("to", "program") => Some(to.value())
        ];

    chat_module_gone(module: &Thing, how: &str) => "title",
        "The person turned off or removed a module that may look into chats. The chats go on without it.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::choice("how", &["stopped", "removed"]) => Some(Value::choice(how))
        ];

    chat_module_gone_more() => "sentence",
        "The text below the title of `chat_module_gone`.",
        [];

    chat_module_gone_needed(module: &Thing, how: &str) => "title",
        "The person turned off or removed a module that some Fonsos' personas need. Those can't use the tools that it checks. All other chats go on without it.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::choice("how", &["stopped", "removed"]) => Some(Value::choice(how))
        ];

    chat_module_gone_needed_more(fonsos: Option<&Names>) => "sentence",
        "The text below the title of `chat_module_gone_needed`.",
        [
            Spec::new("fonsos", ValueType::Names).optional() => fonsos.map(|item| item.value())
        ];

    do_not_allow() => "button",
        "No to the module.",
        [];

    fonso_chat_missing(fonso: &Thing) => "title",
        "A restored Fonso's chat wasn't in the backup.",
        [Spec::thing("fonso", "fonso") => Some(fonso.value())];

    fonso_chat_missing_more() => "sentence",
        "The text below the title of `fonso_chat_missing`.",
        [];

    fonso_chat_not_started(fonso: &Thing) => "title",
        "The first message that starts a Fonso's chat was refused. It's tried again in an hour, or when the model or the folder changes.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_chat_not_started_more() => "sentence",
        "The text below the title of `fonso_chat_not_started`.",
        [];

    fonso_chat_refuses_messages(fonso: &Thing) => "title",
        "The program that runs a Fonso's chat refused a message for good. The others are kept until that program restarts or the Fonso's setup changes.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_chat_refuses_messages_more(fonso: &Thing, waiting: u64) => "sentence",
        "The text below the title of `fonso_chat_refuses_messages`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("waiting", ValueType::Count) => Some(Value::count(waiting))
        ];

    fonso_persona_missing(fonso: &Thing) => "title",
        "The package with a Fonso's persona (its instructions and settings) isn't installed on its computer any more, for example because the computer joined others that don't have it. The Fonso goes on working.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_persona_missing_more(fonso: &Thing) => "sentence",
        "The text below the title of `fonso_persona_missing`. A Fonso's page is its page in Alfonso.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_files_kept(fonso: &Thing) => "title",
        "A Fonso was retired. The files that it made for itself are still on the computer where it worked.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_files_kept_more(fonso: &Thing, folder: &str) => "sentence",
        "The text below the title of `fonso_files_kept`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("folder", ValueType::Name) => Some(Value::name(clean(folder, 400)))
        ];

    fonso_files_left_more(count: u64, files: &str, folder: &str) => "sentence",
        "The text below the title of `fonso_files_stayed_some`, or of `fonso_files_not_archived` when only some are missing. `files` names up to five of them and ends with … when there are more.",
        [
            Spec::new("count", ValueType::Count) => Some(Value::count(count)),
            Spec::new("files", ValueType::Name) => Some(Value::name(clean(files, 700))),
            Spec::new("folder", ValueType::Name) => Some(Value::name(clean(folder, 400)))
        ];

    fonso_files_not_archived(fonso: &Thing, how: &str) => "title",
        "A Fonso was archived, but all or some of the files that it made for itself aren't in the archive.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::choice("how", &["all", "some"]) => Some(Value::choice(how))
        ];

    fonso_files_not_archived_more(folder: &str) => "sentence",
        "The text below the title of `fonso_files_not_archived` when none of the files are in it.",
        [
            Spec::new("folder", ValueType::Name) => Some(Value::name(clean(folder, 400)))
        ];

    fonso_files_not_written(fonso: &Thing) => "title",
        "A Fonso arrived on this computer, but some of the files that it made for itself couldn't be written here, for example because this system doesn't allow their names.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_files_not_written_more(count: u64, files: &str, fonso: &Thing) => "sentence",
        "The text below the title of `fonso_files_not_written`. `files` names up to five of them and ends with … when there are more.",
        [
            Spec::new("count", ValueType::Count) => Some(Value::count(count)),
            Spec::new("files", ValueType::Name) => Some(Value::name(clean(files, 700))),
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_files_stayed(fonso: &Thing) => "title",
        "A Fonso moved, but the files that it made for itself stayed on the old computer.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_files_stayed_more(fonso: &Thing, folder: &str) => "sentence",
        "The text below the title of `fonso_files_stayed`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("folder", ValueType::Name) => Some(Value::name(clean(folder, 400)))
        ];

    fonso_files_stayed_some(fonso: &Thing) => "title",
        "A Fonso moved with the files that it made for itself, but some of them stayed on the old computer.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_folder_not_approved(fonso: &Thing) => "title",
        "The Fonso's folder isn't approved in its project any more, so it gets no messages.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_folder_not_approved_more(waiting: u64) => "sentence",
        "The text below the title of `fonso_folder_not_approved`.",
        [
            Spec::new("waiting", ValueType::Count) => Some(Value::count(waiting))
        ];

    fonso_gets_no_messages(fonso: &Thing) => "title",
        "The program that runs a Fonso's chat has refused its messages for at least five minutes. They are tried again. The refusal's own cause or words follow.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_gets_no_messages_more(waiting: u64) => "sentence",
        "The text below the title of `fonso_gets_no_messages`.",
        [
            Spec::new("waiting", ValueType::Count) => Some(Value::count(waiting))
        ];

    fonso_messages_on_hold(fonso: &Thing) => "title",
        "The program that runs a Fonso's chat refused its messages, and trying again doesn't help until the chat is set up anew.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_messages_on_hold_more(fonso: &Thing, waiting: u64) => "sentence",
        "The text below the title of `fonso_messages_on_hold`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("waiting", ValueType::Count) => Some(Value::count(waiting))
        ];

    fonso_chat_takes_no_changes(fonso: &Thing) => "title",
        "A Fonso's chat can't take new instructions and tools, because something changed that is fixed when a chat begins. It goes on working as before.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_chat_takes_no_changes_more(fonso: &Thing) => "sentence",
        "The text below the title of `fonso_chat_takes_no_changes`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_needs_sign_in(fonso: &Thing) => "title",
        "Nobody is signed in at the provider of the Fonso's model on this computer.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_needs_sign_in_more(provider: &Thing) => "sentence",
        "The text below the title of `fonso_needs_sign_in`.",
        [
            Spec::thing("provider", "provider") => Some(provider.value())
        ];

    fonso_needs_spending_check(fonso: &Thing) => "title",
        "The approval for what the work can cost no longer fits it, so nothing was sent.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_needs_spending_check_more(fonso: &Thing) => "sentence",
        "The text below the title of `fonso_needs_spending_check`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_runs_again(fonso: &Thing) => "title",
        "Good news: an earlier wait ended, and the waiting messages are going out.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_turns_fail(fonso: &Thing, count: u64) => "title",
        "Three or more turns of a Fonso in a row ended with an error. The last one's own cause follows if it gave one.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("count", ValueType::Count) => Some(Value::count(count))
        ];

    fonso_turns_fail_more(since: u64) => "sentence",
        "The text below the title of `fonso_turns_fail`.",
        [
            Spec::new("since", ValueType::Time) => Some(Value::time(since))
        ];

    fonso_admission_wait_notice(fonsos: &Names) => "title",
        "Fonsos can't take messages for ten minutes or longer, because this computer was replaced or its data was restored.",
        [Spec::new("fonsos", ValueType::Names) => Some(fonsos.value())];

    fonso_admission_wait_notice_more(reason: &str) => "sentence",
        "The text below the title of `fonso_admission_wait_notice`: why they can't take messages, and what the person can do. It is about one or more Fonsos, so it names none.",
        [Spec::choice("reason", super::super::restore::ADMISSION_REASONS) => Some(Value::choice(reason))];

    fonso_newest_chat(fonso: &Thing, state: &str) => "title",
        "A Fonso's chat after CortexKit went back to an older state, by an undo of an update or a restore: it goes on in its newest chat, waits for it, or that chat can't be found.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::choice("state", NEWEST_CHAT_STATES) => Some(Value::choice(state))
        ];

    fonso_newest_chat_more(fonso: &Thing, state: &str) => "sentence",
        "The text below the title of `fonso_newest_chat`: what happened and what is done next.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::choice("state", NEWEST_CHAT_STATES) => Some(Value::choice(state))
        ];

    fonso_waits_for_answer(fonso: &Thing, waited: u64) => "title",
        "A question to the person has been open for some time, and the Fonso can't go on without the answer.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("waited", ValueType::Duration) => Some(Value::duration(waited))
        ];

    fonso_waits_for_module(fonso: &Thing, module: &Thing) => "title",
        "The Fonso's persona or chats need a module that the person hasn't allowed.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("module", "module") => Some(module.value())
        ];

    fonso_waits_for_module_more(fonso: &Thing) => "sentence",
        "The text below the title of `fonso_waits_for_module`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_without_account(fonso: &Thing) => "title",
        "None of the accounts that a Fonso can use is free. Its messages are tried again by themselves.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    fonso_without_account_more() => "sentence",
        "The text below the title of `fonso_without_account`.",
        [];

    fonsos_reported_elsewhere() => "title",
        "Two or more Fonsos were reported on another computer in one check, which is no normal move. None of their chats was ended.",
        [];

    fonsos_reported_elsewhere_more() => "sentence",
        "The text below the title of `fonsos_reported_elsewhere`.",
        [];

    fonsos_without_chat(fonsos: &Names) => "sentence",
        "Second paragraph below `records_set_back`: these Fonsos joined after the time to which the records were set back, so their chats aren't known here.",
        [
            Spec::new("fonsos", ValueType::Names) => Some(fonsos.value())
        ];

    hire_again_approve(name: &str) => "title",
        "The persona's installation changed after the first yes, so the hire needs another one.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name))
        ];

    hire_changed() => "sentence",
        "Why the question comes a second time.",
        [];

    hire_fonso(name: &str) => "title",
        "The question in a list; the page behind it has the facts.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name))
        ];

    hire_lives_on(on: &Thing) => "sentence",
        "The computer on which it will live.",
        [
            Spec::thing("on", "computer") => Some(on.value())
        ];

    hire_model(model: &Thing) => "sentence",
        "Its model.",
        [
            Spec::thing("model", "model") => Some(model.value())
        ];

    hire_persona(persona: &str) => "sentence",
        "The persona of the proposed Fonso.",
        [
            Spec::new("persona", ValueType::Name) => Some(Value::name(persona))
        ];

    hire_program(program: &Thing) => "sentence",
        "The program that its chat runs in.",
        [
            Spec::thing("program", "program") => Some(program.value())
        ];

    hire_purpose() => "label",
        "What the new Fonso is for; the Fonso's own words follow.",
        [];

    hire_starts_in(folder: &str) => "sentence",
        "The folder in which its chat starts.",
        [
            Spec::new("folder", ValueType::Name) => Some(Value::name(folder))
        ];

    hire_tag(tag: &str) => "sentence",
        "The short word by which other Fonsos address it.",
        [
            Spec::new("tag", ValueType::Name) => Some(Value::name(tag))
        ];

    hire_workspace_head(name: &str) => "title",
        "The same for the Fonso that leads a workspace.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name))
        ];

    hook_answer_add() => "sentence",
        "What the module may do.",
        [];

    hook_answer_read() => "sentence",
        "What the module may do.",
        [];

    hook_call_ask() => "sentence",
        "What the module may do.",
        [];

    hook_call_change() => "sentence",
        "What the module may do.",
        [];

    hook_call_stop() => "sentence",
        "What the module may do. A tool call is one step of a Fonso, such as a command or a changed file.",
        [];

    hook_message_add() => "sentence",
        "What the module may do.",
        [];

    hook_message_change() => "sentence",
        "What the module may do.",
        [];

    hook_message_read() => "sentence",
        "What the module may do.",
        [];

    hook_new() => "sentence",
        "Stands before a line that the last yes doesn't cover, on a card for more.",
        [];

    hook_only_count(count: u64) => "sentence",
        "The same with more than five tools; their names stand in a fact of the card.",
        [
            Spec::new("count", ValueType::Count) => Some(Value::count(count))
        ];

    hook_only_tools(tools: &Names) => "sentence",
        "After one of the lines about tool calls or results: it holds for these tools only, at most five.",
        [
            Spec::new("tools", ValueType::Names) => Some(tools.value())
        ];

    hook_removed_both() => "sentence",
        "After the person took the permission back, below the row on the Permissions page.",
        [];

    hook_removed_changes() => "sentence",
        "The same when the module only changed what the Fonsos see.",
        [];

    hook_removed_checks() => "sentence",
        "The same when the module only checked tool calls.",
        [];

    hook_result_add() => "sentence",
        "What the module may do.",
        [];

    hook_result_change() => "sentence",
        "What the module may do.",
        [];

    hook_result_read() => "sentence",
        "What the module may do.",
        [];

    hook_tools(what: &str) => "label",
        "Label of a list of more than five tool names, for the line that says `hook_only_count`.",
        [
            Spec::choice("what", &["call_stop", "call_ask", "call_change", "result_change", "result_add", "result_read"]) => Some(Value::choice(what))
        ];

    hook_until_removed(on: &Thing) => "sentence",
        "How far the yes goes. Always on the card.",
        [
            Spec::thing("on", "computer") => Some(on.value())
        ];

    hook_waits_calls() => "sentence",
        "What happens while the module isn't running.",
        [];

    hook_waits_messages() => "sentence",
        "What happens while the module isn't running.",
        [];

    hook_waits_results() => "sentence",
        "What happens while the module isn't running.",
        [];

    import_brought_nothing(chats: u64) => "title",
        "An import ended, and nothing came over. `chats` is 0 when only memories and notes of projects were to come.",
        [
            Spec::new("chats", ValueType::Count) => Some(Value::count(chats))
        ];

    import_brought_nothing_more(again: &str) => "sentence",
        "The text below the title of `import_brought_nothing`.",
        [
            Spec::choice("again", &["yes", "no"]) => Some(Value::choice(again))
        ];

    import_finished(chats: u64) => "title",
        "Good news: an import ended, and everything came over. `chats` is 0 when only memories and notes of projects were brought over.",
        [
            Spec::new("chats", ValueType::Count) => Some(Value::count(chats))
        ];

    import_finished_in_part(ready: u64, chats: u64) => "title",
        "An import ended, and some of its chats didn't come over.",
        [
            Spec::new("ready", ValueType::Count) => Some(Value::count(ready)),
            Spec::new("chats", ValueType::Count) => Some(Value::count(chats))
        ];

    import_finished_in_part_more(again: &str) => "sentence",
        "The text below the title of `import_finished_in_part`.",
        [
            Spec::choice("again", &["yes", "no"]) => Some(Value::choice(again))
        ];

    import_finished_more() => "sentence",
        "The text below the title of `import_finished`.",
        [];

    import_long_chats() => "sentence",
        "Last sentence when at least one chat came over.",
        [];

    import_projects_failed(projects: u64) => "sentence",
        "How many projects' memories and notes didn't come over. Stands before the sentence that says where to see why.",
        [
            Spec::new("projects", ValueType::Count) => Some(Value::count(projects))
        ];

    import_projects_in_part(ready: u64, projects: u64) => "title",
        "An import of nothing but memories and notes ended, and only some projects' came over.",
        [
            Spec::new("ready", ValueType::Count) => Some(Value::count(ready)),
            Spec::new("projects", ValueType::Count) => Some(Value::count(projects))
        ];

    import_projects_missing(chats: u64) => "title",
        "An import ended. All chats came over, but the memories and notes of some projects didn't.",
        [
            Spec::new("chats", ValueType::Count) => Some(Value::count(chats))
        ];

    import_see_why(again: &str) => "sentence",
        "Where the reasons are, after `import_projects_failed` or below `import_projects_in_part`.",
        [
            Spec::choice("again", &["yes", "no"]) => Some(Value::choice(again))
        ];

    install_persona(name: &str, version: &str) => "label",
        "A persona that is installed.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name)),
            Spec::new("version", ValueType::Name) => Some(Value::name(version))
        ];

    install_persona_needed(name: &str, version: &str) => "label",
        "A persona that another one builds on, installed with it.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name)),
            Spec::new("version", ValueType::Name) => Some(Value::name(version))
        ];

    install_role(name: &str, version: &str) => "label",
        "A role for workers that is installed.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name)),
            Spec::new("version", ValueType::Name) => Some(Value::name(version))
        ];

    install_skill(name: &str, version: &str) => "label",
        "A skill that is installed.",
        [
            Spec::new("name", ValueType::Name) => Some(Value::name(name)),
            Spec::new("version", ValueType::Name) => Some(Value::name(version))
        ];

    message_delivered_late(fonso: &Thing) => "title",
        "A message that was reported as not delivered did arrive.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    message_delivered_late_more(to: Option<&Thing>) => "sentence",
        "The text below the title of `message_delivered_late`.",
        [
            Spec::thing("to", "computer").optional() => to.map(|item| item.value())
        ];

    message_not_delivered(fonso: &Thing) => "title",
        "The person's message couldn't be passed on to the computer on which the Fonso lives. One of the three `message_not_delivered_…` texts stands below.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    message_not_delivered_file(fonso: &Thing, to: Option<&Thing>) => "sentence",
        "A message with a file can't be passed on to another computer yet.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "computer").optional() => to.map(|item| item.value())
        ];

    message_not_delivered_long(fonso: &Thing, to: Option<&Thing>) => "sentence",
        "The message is too long to be passed on to another computer.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "computer").optional() => to.map(|item| item.value())
        ];

    message_not_delivered_offline(fonso: &Thing, to: Option<&Thing>, waited: u64) => "sentence",
        "The other computer wasn't reachable for days. The start of the message follows as its own paragraph.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "computer").optional() => to.map(|item| item.value()),
            Spec::new("waited", ValueType::Duration) => Some(Value::duration(waited))
        ];

    module() => "label",
        "Label of the module's name on the card.",
        [];

    module_answer_faulty(module: &Thing) => "sentence",
        "Why an allowed module isn't used, below its row on the Permissions page.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    module_as_before_until_answer(module: &Thing) => "sentence",
        "What holds while a card for more is open.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    module_chats_go_on() => "sentence",
        "What that means for the chats when they don't need the module. Follows one of the reasons.",
        [];

    module_chats_wait() => "sentence",
        "What that means for the chats when they need the module. Follows one of the reasons.",
        [];

    module_denied(module: &Thing) => "sentence",
        "A row on the Permissions page: the person said no to the module.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    module_denied_more(module: &Thing) => "sentence",
        "The same when an earlier yes still stands and the person said no to more.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    module_needs_newer(module: &Thing, programs: &str) => "sentence",
        "Why an allowed module isn't used. `programs` are the ones that run the chats.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::choice("programs", &["broca", "thalamus", "both"]) => Some(Value::choice(programs))
        ];

    module_not_answering(module: &Thing) => "sentence",
        "Why an allowed module isn't used.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    module_not_supported(module: &Thing, programs: &str) => "sentence",
        "Why an allowed module isn't used. `programs` are the ones that run the chats.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::choice("programs", &["broca", "thalamus", "both"]) => Some(Value::choice(programs))
        ];

    module_program_too_old(module: &Thing, programs: &str) => "sentence",
        "Why an allowed module isn't used. `programs` are the ones that run the chats.",
        [
            Spec::thing("module", "module") => Some(module.value()),
            Spec::choice("programs", &["broca", "thalamus", "both"]) => Some(Value::choice(programs))
        ];

    module_refused_to_say(module: &Thing) => "sentence",
        "Why an allowed module isn't used.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    module_unused_until_answer(module: &Thing) => "sentence",
        "What holds while the card is open.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    move_unconfirmed(fonso: &Thing, to: Option<&Thing>) => "title",
        "A Fonso runs on the other computer, but that one hasn't confirmed within an hour that it has all of its data. The copy here stays.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "computer").optional() => to.map(|item| item.value())
        ];

    move_unconfirmed_more() => "sentence",
        "The text below the title of `move_unconfirmed`.",
        [];

    program() => "label",
        "Label of the path of the module's program.",
        [];

    program_takes_no_messages(module: &Thing) => "title",
        "The program that runs the chats of these Fonsos has taken no message for some time. The messages are kept.",
        [
            Spec::thing("module", "module") => Some(module.value())
        ];

    program_takes_no_messages_more(fonsos: &Names, stuck: u64) => "sentence",
        "The text below the title of `program_takes_no_messages`.",
        [
            Spec::new("fonsos", ValueType::Names) => Some(fonsos.value()),
            Spec::new("stuck", ValueType::Duration) => Some(Value::duration(stuck))
        ];

    project_folder_gone() => "title",
        "The folder of a project was taken out of it while chats worked there, and no other folder took its place.",
        [];

    project_folder_gone_more(folder: &str) => "sentence",
        "The text below the title of `project_folder_gone`.",
        [
            Spec::new("folder", ValueType::Name) => Some(Value::name(clean(folder, 400)))
        ];

    records_set_back() => "title",
        "An update was undone or a backup was put back, so what happened in between is missing in the records.",
        [];

    records_set_back_more(from: u64, to: u64) => "sentence",
        "The text below the title of `records_set_back`.",
        [
            Spec::new("from", ValueType::Time) => Some(Value::time(from)),
            Spec::new("to", ValueType::Time) => Some(Value::time(to))
        ];

    retire_fonso(fonso: &Thing) => "title",
        "The question whether a hired Fonso is retired for good.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value())
        ];

    retire_means() => "sentence",
        "What a yes to retiring does.",
        [];

    room_copy_removed(room: &str) => "title",
        "This computer's copy of a shared room couldn't be rebuilt and is gone from this computer. The other computers keep theirs. `room_why` follows.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_flows_again() => "sentence",
        "What the notice says once the trouble is over.",
        [];

    room_gets_nothing(room: &str) => "title",
        "A shared room gets nothing from the other computers any more.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_holds_posts(room: &str) => "title",
        "Posts of a shared room wait, because it isn't known on which computer a member lives.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_holds_posts_more() => "sentence",
        "The text below the title of `room_holds_posts`.",
        [];

    room_only_here(room: &str) => "title",
        "A damaged shared room was cut off from the other computers and goes on here, whole.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_only_here_more() => "sentence",
        "The text below the title of `room_only_here`.",
        [];

    room_partly_rebuilt(room: &str) => "title",
        "The repair brought back only a part. `room_why` stands before the body's sentence.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_partly_rebuilt_more(back: u64, before: Option<u64>) => "sentence",
        "The text below the title of `room_partly_rebuilt`.",
        [
            Spec::new("back", ValueType::Count) => Some(Value::count(back)),
            Spec::new("before", ValueType::Count).optional() => before.map(|before| Value::count(before))
        ];

    room_paused_damaged(room: &str) => "title",
        "One message of a shared room can't be read, and the ones behind it wait.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_paused_damaged_more() => "sentence",
        "The text below the title of `room_paused_damaged`.",
        [];

    room_posts_carried() => "sentence",
        "Stands before `room_why` when this computer's own posts were passed on first.",
        [];

    room_rebuilt(room: &str) => "title",
        "This computer's copy of a shared room was damaged and is whole again.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_rebuilt_more() => "sentence",
        "The text below the title of `room_rebuilt`.",
        [];

    room_still_damaged(room: &str) => "title",
        "The repair of this computer's copy failed and changed nothing. `room_why` stands before the body's sentence.",
        [
            Spec::new("room", ValueType::Name) => Some(Value::name(room))
        ];

    room_still_damaged_more() => "sentence",
        "The text below the title of `room_still_damaged`.",
        [];

    room_why(why: &str) => "sentence",
        "Why the repair of a room's copy failed.",
        [
            Spec::choice("why", &["incomplete", "gap", "unreadable", "not_received"]) => Some(Value::choice(why))
        ];

    rooms_not_allowed() => "title",
        "This computer has no permission for the rooms that the computers share.",
        [];

    rooms_not_allowed_more() => "sentence",
        "The text below the title of `rooms_not_allowed`.",
        [];

    rooms_paused_identity() => "title",
        "The shared rooms know this computer under another identity, so they don't take part here.",
        [];

    rooms_paused_identity_more() => "sentence",
        "The text below the title of `rooms_paused_identity`.",
        [];

    rooms_stuck() => "title",
        "The next post to send was written by another computer, so nothing goes out.",
        [];

    rooms_stuck_more() => "sentence",
        "The text below the title of `rooms_stuck`.",
        [];

    runs_scripts(scripts: &Names) => "sentence",
        "The scripts that a skill brings along and that a Fonso may run.",
        [
            Spec::new("scripts", ValueType::Names) => Some(scripts.value())
        ];

    spend_limit_too_little_left(limit: Money, period: &str) => "title",
        "The next paid step can cost more than what a spend limit has left. It goes on by itself when there is room.",
        [
            Spec::new("limit", ValueType::Money) => Some(limit.value()),
            Spec::choice("period", &["day", "month", "other"]) => Some(Value::choice(period))
        ];

    spend_limit_too_little_left_more(left: Money, used: Money, resets: u64, covers: &str, name: Option<&str>) => "sentence",
        "The text below the title of `spend_limit_too_little_left`.",
        [
            Spec::new("left", ValueType::Money) => Some(left.value()),
            Spec::new("used", ValueType::Money) => Some(used.value()),
            Spec::new("resets", ValueType::Time) => Some(Value::time(resets)),
            Spec::choice("covers", &["everything", "fonso", "project", "sign_in", "other"]) => Some(Value::choice(covers)),
            Spec::new("name", ValueType::Name).optional() => name.map(|item| Value::name(clean(item, 400)))
        ];

    spend_limit_used_up(limit: Money, period: &str) => "title",
        "A spend limit that the person set is used up, so paid work is refused until it resets.",
        [
            Spec::new("limit", ValueType::Money) => Some(limit.value()),
            Spec::choice("period", &["day", "month", "other"]) => Some(Value::choice(period))
        ];

    spend_limit_used_up_more(used: Money, resets: u64, covers: &str, name: Option<&str>) => "sentence",
        "The text below the title of `spend_limit_used_up`.",
        [
            Spec::new("used", ValueType::Money) => Some(used.value()),
            Spec::new("resets", ValueType::Time) => Some(Value::time(resets)),
            Spec::choice("covers", &["everything", "fonso", "project", "sign_in", "other"]) => Some(Value::choice(covers)),
            Spec::new("name", ValueType::Name).optional() => name.map(|item| Value::name(clean(item, 400)))
        ];

    turn_too_long(requested: u64, window: u64) => "sentence",
        "The last error below `fonso_turns_fail` when the chat had grown too long for the model.",
        [
            Spec::new("requested", ValueType::Count) => Some(Value::count(requested)),
            Spec::new("window", ValueType::Count) => Some(Value::count(window))
        ];

    turn_too_long_unknown() => "sentence",
        "The same without the numbers.",
        [];

    work_stuck(fonso: &Thing, kind: &str) => "title",
        "Work that a Fonso gave to a worker, to research or to an Athena review made no progress, and the Fonso didn't repair it after two alerts.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::choice("kind", &["worker", "research", "review", "other"]) => Some(Value::choice(kind))
        ];

    work_stuck_more(fonso: &Thing, stuck: u64) => "sentence",
        "The text below the title of `work_stuck`.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::new("stuck", ValueType::Duration) => Some(Value::duration(stuck))
        ];

    work_waits_for_any_room() => "title",
        "The same when no single model is to blame: every model that this work may use is used up or busy.",
        [];

    work_waits_for_any_room_more(count: u64, since: u64, next: u64) => "sentence",
        "The text below the title of `work_waits_for_any_room`.",
        [
            Spec::new("count", ValueType::Count) => Some(Value::count(count)),
            Spec::new("since", ValueType::Time) => Some(Value::time(since)),
            Spec::new("next", ValueType::Time) => Some(Value::time(next))
        ];

    work_waits_for_paid_choice() => "title",
        "The only model that could do the waiting work needs a key that is paid per use, and the person hasn't said yet whether Fonsos may use it.",
        [];

    work_waits_for_paid_choice_more() => "sentence",
        "The text below the title of `work_waits_for_paid_choice`. The page is in Alfonso; use its name there.",
        [];

    work_waits_for_room(model: &Thing) => "title",
        "Work and Fonsos wait because every account of their model is used up or busy. They go on by themselves.",
        [
            Spec::thing("model", "model") => Some(model.value())
        ];

    work_waits_for_room_more(count: u64, since: u64, next: u64) => "sentence",
        "The text below the title of `work_waits_for_room`.",
        [
            Spec::new("count", ValueType::Count) => Some(Value::count(count)),
            Spec::new("since", ValueType::Time) => Some(Value::time(since)),
            Spec::new("next", ValueType::Time) => Some(Value::time(next))
        ];

    worker_folder_not_joined() => "title",
        "A project's folder was moved. The folder in which a coding worker did its work isn't connected to the new place yet.",
        [];

    worker_folder_not_joined_more(folder: &str) => "sentence",
        "The text below the title of `worker_folder_not_joined`. The command at its end is typed as it is, so it stays in English.",
        [
            Spec::new("folder", ValueType::Name) => Some(Value::name(clean(folder, 400)))
        ];

    your_chats() => "label",
        "Heading of a row on the Permissions page: the permission is about the person's chats.",
        [];
}
