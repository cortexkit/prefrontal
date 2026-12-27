use super::*;

phrases! {
    change_given_up(fonso: &Thing, from: &Thing) => "title",
        "The change of a Fonso to another program was given up before anything moved. One of the `change_…` texts stands below and says why.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("from", "program") => Some(from.value())
        ];

    change_not_possible(why: &str, from: &Thing, to: &Thing) => "sentence",
        "Why the change couldn't begin or go on. Nothing moved.",
        [
            Spec::choice("why", &["unknown_chat", "memory_moving", "memory_moved", "busy", "needs_an_answer", "memory_behind", "summaries_off", "other_change_open", "no_cut", "no_history", "memory_not_ready", "memory_refused", "older_messages_differ", "older_messages_not_saved", "older_messages_not_read", "memory_left_behind", "other"]) => Some(Value::choice(why)),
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

    move_unconfirmed(fonso: &Thing, to: Option<&Thing>) => "title",
        "A Fonso runs on the other computer, but that one hasn't confirmed within an hour that it has all of its data. The copy here stays.",
        [
            Spec::thing("fonso", "fonso") => Some(fonso.value()),
            Spec::thing("to", "computer").optional() => to.map(|item| item.value())
        ];

    move_unconfirmed_more() => "sentence",
        "The text below the title of `move_unconfirmed`.",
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

    records_set_back() => "title",
        "An update was undone or a backup was put back, so what happened in between is missing in the records.",
        [];

    records_set_back_more(from: u64, to: u64) => "sentence",
        "The text below the title of `records_set_back`.",
        [
            Spec::new("from", ValueType::Time) => Some(Value::time(from)),
            Spec::new("to", ValueType::Time) => Some(Value::time(to))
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
}
