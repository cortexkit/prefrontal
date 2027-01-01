# Yes to the module.
allow = Allow

# The question whether a module that somebody else made may look into the person's chats.
allow_module = Allow “{ $module }” in your chats on { $on }?

# The same question when the module already has a yes and now wants to do more.
allow_module_more = Allow “{ $module }” to do more in your chats on { $on }?

# The change of a Fonso to another program was given up before anything moved. One of the `change_…` texts stands below and says why.
change_given_up = { $fonso } stays on { $from }.

# Why the change couldn't begin or go on. Nothing moved.
change_not_possible = The change from { $from } to { $to } was given up. { $why ->
        [unknown_chat] { -context-and-memory-manager } doesn’t know the Fonso’s chat, so its memory can’t come along.
        [memory_moving] The Fonso’s memory is already being moved.
        [memory_moved] The Fonso’s memory was already moved somewhere else.
        [busy] The Fonso’s chat was busy with another job. Try again later.
        [needs_an_answer] The Fonso has to answer once in its chat before its memory can come along. Send it a message, then try again.
        [memory_behind] The Fonso’s newest messages aren’t in its memory yet. Try again in a few minutes.
        [summaries_off] Summaries are off for the Fonso’s chat, so its memory can’t come along.
        [other_change_open] Another change of the Fonso’s chat is already open.
        [no_cut] The Fonso’s history can’t be split safely right now. Try again after its next answer.
        [no_history] The Fonso’s chat has no history yet, so there’s nothing to take along.
        [memory_not_ready] The Fonso’s memory wasn’t ready within 15 minutes. Try again later.
        [memory_refused] { -context-and-memory-manager } found something in the Fonso’s memory that can’t come along yet.
        [older_messages_differ] The list of the Fonso’s older messages doesn’t match the one from its last change. Trying again won’t help before an update.
        [older_messages_not_saved] { $from } can’t save the Fonso’s older messages for { $to } yet.
        [older_messages_not_read] { $to } can’t read the Fonso’s older messages yet. Update { -cortexkit }, then try again.
        [not_enough_space] This computer doesn’t have enough free disk space. Free some, then try again.
        [memory_left_behind] { $to } didn’t get the Fonso’s memory. Try again. If it stops there again, { $from } needs an update.
        [spending_limit] The Fonso’s chat needed a summary first, but a spending limit is reached. Raise the limit, or try again when it starts anew.
       *[other] Nothing moved. The Fonso’s page says more.
    }

# A part of CortexKit refused a step, gave no answer for ten minutes, or gave one that this version can't read.
change_part_failed = { $how ->
        [refused] { $module } refused a step of the change to { $to }, so nothing moved.
        [silent] { $module } gave no answer for ten minutes, so the change to { $to } was given up and nothing moved.
       *[not_understood] { $module } gave an answer that this version of { -cortexkit } can’t read, so the change to { $to } was given up and nothing moved.
    }

# A step before the move made no progress for an hour.
change_stalled = { $step ->
        [summary] The summary of its history made no progress for an hour, so the change to { $to } was given up.
        [check] The check of its memory didn’t finish within an hour, so the change to { $to } was given up.
       *[saving] Saving its older messages made no progress for an hour, so the change to { $to } was given up.
    } Try again later.

# The change of a Fonso to another program stopped halfway. The Fonso gets no messages until the person tries again and the change is finished.
change_stuck = { $fonso }’s change to { $to } stopped halfway.

# The text below the title of `change_stuck`.
change_stuck_more = Its messages wait until the change is finished. Open { $fonso }’s page to see why it stopped, and try again there.

# The Fonso's answer is paused, and a change can only begin after an answer.
change_turn_paused = { $why ->
        [limit] Its answer waits until the limit of its model’s account resets, and a change can only begin after an answer. Stop that answer, then try again.
        [spending] Its answer waits for your decision about a spending limit, and a change can only begin after an answer. Decide or stop the answer, then try again.
        [sign_in] Its answer waits until you sign in to its model’s account again, and a change can only begin after an answer. Sign in or stop the answer, then try again.
       *[other] Its answer is paused, and a change can only begin after an answer. Stop that answer, then try again.
    }

# The Fonso was still answering after 15 minutes.
change_turn_too_long = It was still answering after 15 minutes, so the change to { $to } was given up. Try again when it has answered.

# The last step of a change waits for the new program and goes on by itself.
change_waits = { $to } isn’t ready for { $fonso } yet.

# The text below the title of `change_waits`.
change_waits_more = The chat is saved, and the change goes on by itself as soon as { $to } answers. You don’t have to do anything.

# The person turned off or removed a module that may look into chats. The chats go on without it.
chat_module_gone = { $how ->
        [removed] { $computer ->
            [here] { $module } was removed from this computer.
            [unnamed] { $module } was removed from a computer.
           *[other] { $module } was removed from { $computer }.
        }
       *[stopped] { $computer ->
            [here] { $module } was turned off on this computer.
            [unnamed] { $module } was turned off on a computer.
           *[other] { $module } was turned off on { $computer }.
        }
    }

# The text below the title of `chat_module_gone`.
chat_module_gone_more = Your chats go on without it. What it would have checked or changed now goes to the model as it is.

# The person turned off or removed a module that some Fonsos' personas need. Those can't use the tools that it checks. All other chats go on without it.
chat_module_gone_needed = { $how ->
        [removed] { $computer ->
            [here] { $module } was removed from this computer.
            [unnamed] { $module } was removed from a computer.
           *[other] { $module } was removed from { $computer }.
        }
       *[stopped] { $computer ->
            [here] { $module } was turned off on this computer.
            [unnamed] { $module } was turned off on a computer.
           *[other] { $module } was turned off on { $computer }.
        }
    }

# The text below the title of `chat_module_gone_needed`.
chat_module_gone_needed_more = { $fonsos ->
        [missing] A Fonso needs it, and can’t use the tools that it checks until it’s back.
        [one] { $fonsos } needs it, and can’t use the tools that it checks until it’s back.
       *[other] These Fonsos need it, and can’t use the tools that it checks until it’s back: { $fonsos }.
    } Your other chats go on without it.

# No to the module.
do_not_allow = Don’t allow

# The first message that starts a Fonso's chat was refused. It's tried again in an hour, or when the model or the folder changes.
fonso_chat_not_started = { $fonso }’s chat didn’t start.

# A restored Fonso's chat wasn't in the backup.
fonso_chat_missing = { $fonso }’s chat isn’t in the backup.

# The text below the title of `fonso_chat_missing`.
fonso_chat_missing_more = Its board, tasks and messages are here, but it can’t answer without its chat. Bring back another backup that has the chat, or hire a new Fonso for its work.

# The text below the title of `fonso_chat_not_started`.
fonso_chat_not_started_more = Its waiting messages are kept. The next try is within an hour, or at once when you change its model or its project folder.

# The program that runs a Fonso's chat refused a message for good. The others are kept until that program restarts or the Fonso's setup changes.
fonso_chat_refuses_messages = { $fonso }’s chat refuses its messages.

# The text below the title of `fonso_chat_refuses_messages`.
fonso_chat_refuses_messages_more = { $waiting ->
        [1] The waiting message is kept. It’s
       *[other] All { $waiting } waiting messages are kept. They’re
    } tried again when the program that runs the chat restarts, or when you change { $fonso }’s setup.

# The package with a Fonso's persona (its instructions and settings) isn't installed on its computer any more, for example because the computer joined others that don't have it. The Fonso goes on working.
fonso_persona_missing = { $computer ->
        [here] { $fonso }’s persona isn’t installed on this computer any more.
        [unnamed] { $fonso }’s persona isn’t installed on its computer any more.
       *[other] { $fonso }’s persona isn’t installed on { $computer } any more.
    }

# The text below the title of `fonso_persona_missing`. A Fonso's page is its page in Alfonso.
fonso_persona_missing_more = { $fonso } goes on with the instructions and tools that it has. To change something about it, install the persona again from the Catalog, or choose another one on { $fonso }’s page.

# A Fonso was retired. The files that it made for itself are still on the computer where it worked.
fonso_files_kept = { $computer ->
        [here] { $fonso }’s own files are still on this computer.
        [unnamed] { $fonso }’s own files are still on a computer.
       *[other] { $fonso }’s own files are still on { $computer }.
    }

# The text below the title of `fonso_files_kept`.
fonso_files_kept_more = { $fonso } is retired, but its files aren’t deleted. They are in { $folder }. Copy what you want to keep. Then you can delete the folder.

# A Fonso moved, but the files that it made for itself stayed on the old computer.
fonso_files_stayed = { $computer ->
        [here] { $fonso }’s own files stayed on this computer.
        [unnamed] { $fonso }’s own files stayed on the old computer.
       *[other] { $fonso }’s own files stayed on { $computer }.
    }

# The text below the title of `fonso_files_stayed`.
fonso_files_stayed_more = They are in { $folder }. Copy the ones that it needs to its new computer, and ask { $fonso } there which folder it works in.

# The text below the title of `fonso_files_stayed_some`, or of `fonso_files_not_archived` when only some are missing. `files` names up to five of them and ends with … when there are more.
fonso_files_left_more = All the files are still in { $folder }. { $count ->
        [1] Left out: { $files }
       *[other] { $count } files were left out: { $files }
    }

# A Fonso was archived, but all or some of the files that it made for itself aren't in the archive.
fonso_files_not_archived = { $how ->
        [all] { $fonso }’s own files aren’t in the archive.
       *[some] Some of { $fonso }’s own files aren’t in the archive.
    }

# The text below the title of `fonso_files_not_archived` when none of the files are in it.
fonso_files_not_archived_more = The files are still in { $folder }. Archiving doesn’t delete them.

# A Fonso arrived on this computer, but some of the files that it made for itself couldn't be written here, for example because this system doesn't allow their names.
fonso_files_not_written = { $computer ->
        [here] Some of { $fonso }’s own files couldn’t be written on this computer.
        [unnamed] Some of { $fonso }’s own files couldn’t be written on its new computer.
       *[other] Some of { $fonso }’s own files couldn’t be written on { $computer }.
    }

# The text below the title of `fonso_files_not_written`. `files` names up to five of them and ends with … when there are more.
fonso_files_not_written_more = All the files are still on the computer that { $fonso } came from. { $count ->
        [1] Left out: { $files }
       *[other] { $count } files were left out: { $files }
    }

# A Fonso moved with the files that it made for itself, but some of them stayed on the old computer.
fonso_files_stayed_some = { $computer ->
        [here] Some of { $fonso }’s own files stayed on this computer.
        [unnamed] Some of { $fonso }’s own files stayed on the old computer.
       *[other] Some of { $fonso }’s own files stayed on { $computer }.
    }

# The Fonso's folder isn't approved in its project any more, so it gets no messages.
fonso_folder_not_approved = { $fonso } waits until you approve its folder.

# The text below the title of `fonso_folder_not_approved`.
fonso_folder_not_approved_more = { $waiting ->
        [1] The waiting message is kept.
       *[other] All { $waiting } waiting messages are kept.
    } As soon as you approve the folder in its project, everything goes out.

# The program that runs a Fonso's chat has refused its messages for at least five minutes. They are tried again. The refusal's own cause or words follow.
fonso_gets_no_messages = { $fonso } isn’t receiving messages.

# The text below the title of `fonso_gets_no_messages`.
fonso_gets_no_messages_more = The program that runs its chat keeps refusing them. { $waiting ->
        [1] The waiting message is kept and tried again.
       *[other] All { $waiting } waiting messages are kept and tried again.
    }

# The program that runs a Fonso's chat refused its messages, and trying again doesn't help until the chat is set up anew.
fonso_messages_on_hold = { $fonso }’s messages are on hold.

# The text below the title of `fonso_messages_on_hold`.
fonso_messages_on_hold_more = The program that runs its chat refused them, and trying again doesn’t help. { $waiting ->
        [1] The waiting message is kept.
       *[other] All { $waiting } waiting messages are kept.
    } Everything goes out once the chat is set up anew, for example when { $fonso } changes to another program.

# A Fonso's chat can't take new instructions and tools, because something changed that is fixed when a chat begins. It goes on working as before.
fonso_chat_takes_no_changes = New instructions and tools don’t reach { $fonso } any more.

# The text below the title of `fonso_chat_takes_no_changes`.
fonso_chat_takes_no_changes_more = CortexKit changed something that is fixed when a chat begins. { $fonso } still works as before. To bring it up to date, move it to another program: that begins a new chat and keeps its history.

# Nobody is signed in at the provider of the Fonso's model on this computer.
fonso_needs_sign_in = { $fonso } needs a sign-in.

# The text below the title of `fonso_needs_sign_in`.
fonso_needs_sign_in_more = { $computer ->
        [here] It works with { $company }, and nobody is signed in there on this computer.
        [unnamed] It works with { $company }, and nobody is signed in there on its computer.
       *[other] It works with { $company }, and nobody is signed in there on { $computer }.
    } Sign in, or give it another model. Its messages wait until then.

# The approval for what the work can cost no longer fits it, so nothing was sent.
fonso_needs_spending_check = { $fonso } waits for a new check of the cost.

# The text below the title of `fonso_needs_spending_check`.
fonso_needs_spending_check_more = The approval from before doesn’t fit this work any more, so nothing was sent. Write to { $fonso } to go on. The cost is checked again then.

# Good news: an earlier wait ended, and the waiting messages are going out.
fonso_runs_again = { $fonso } runs again, and its waiting messages are going out.

# Three or more turns of a Fonso in a row ended with an error. The last one's own cause follows if it gave one.
fonso_turns_fail = { $fonso } can’t answer: its last { $count } turns ended with an error.

# The text below the title of `fonso_turns_fail`.
fonso_turns_fail_more = This began at { $since }. Its messages wait until a turn works again.

# Fonsos can't take messages for ten minutes or longer, because this computer was replaced or its data was restored.
fonso_admission_wait_notice = { $computer ->
        [here] { $fonsos } can’t take messages on this computer right now.
        [unnamed] { $fonsos } can’t take messages on one of your computers right now.
       *[other] { $fonsos } can’t take messages on { $computer } right now.
    }

# The text below the title of `fonso_admission_wait_notice`: why they can't take messages, and what the person can do. It is about one or more Fonsos, so it names none.
fonso_admission_wait_notice_more = { $reason ->
        [computer_replaced] The computer was replaced by another one, and messages are answered there.
        [residence_pending] The computer’s data was copied or restored, and CortexKit still has to confirm which Fonsos work on it. Messages wait until then. Make sure that the computer is online. If it stays like this, check for updates.
        [replacement_summary_pending] The computer is used again after another one had taken its place, and CortexKit is still finding out which work was cut off. Messages wait until then.
        [folder_not_approved] The data comes from a backup, and the project’s folder isn’t approved on the computer yet. Approve it, or choose where the folder is now. Messages wait until then.
        [restored_chat_pending] The data comes from a backup, and CortexKit is still checking the chat with the program that runs it. Messages wait until then.
       *[restored_chat_missing] There is no chat on the computer, and nobody can answer without one. Bring back a backup that has the chat, or hire a new Fonso for the work.
    }

# A Fonso's chat after CortexKit went back to an older state, by an undo of an update or a restore: it goes on in its newest chat, waits for it, or that chat can't be found.
fonso_newest_chat = { $state ->
        [goes_on] { $fonso } goes on in its newest chat.
        [not_yet] { $fonso } can’t go on in its newest chat yet.
        [not_found] { $fonso }’s newest chat can’t be found.
        [not_known] { $fonso } can’t go on yet.
       *[newer_gone] { $fonso } stays in its current chat.
    }

# The text below the title of `fonso_newest_chat`: what happened and what is done next.
fonso_newest_chat_more = { $state ->
        [goes_on] After CortexKit went back to an older state, it knew only an older chat of { $fonso }. It has found the newest one, and { $fonso } works there now.
        [not_yet] After CortexKit went back to an older state, { $fonso } has to change over to its newest chat, and the program that runs that chat doesn’t accept the change yet. Its messages wait, and CortexKit keeps trying.
        [not_found] After CortexKit went back to an older state, it knows only an older chat of { $fonso }, which has ended. Its messages wait, and CortexKit looks again every hour. If { $fonso } worked on another of your computers, start that computer.
        [not_known] CortexKit went back to an older state, so it first has to find out which chat of { $fonso } is the newest. The program that knows it doesn’t answer yet. The messages for { $fonso } wait, and CortexKit keeps asking.
       *[newer_gone] You chose the newer chat, but it isn’t there any more. { $fonso } goes on in its current chat.
    }

# A question to the person has been open for some time, and the Fonso can't go on without the answer.
fonso_waits_for_answer = { $fonso } has waited { $waited } for your answer.

# The Fonso's persona or chats need a module that the person hasn't allowed.
fonso_waits_for_module = { $fonso } waits for { $module }, which you haven’t allowed in its chats.

# The text below the title of `fonso_waits_for_module`.
fonso_waits_for_module_more = Allow it there, or give { $fonso } another persona.

# None of the accounts that a Fonso can use is free. Its messages are tried again by themselves.
fonso_without_account = { $fonso } can’t run, because no account for its model is free.

# The text below the title of `fonso_without_account`.
fonso_without_account_more = Its messages are kept and go out as soon as an account is free, or when you give it another model.

# Two or more Fonsos were reported on another computer in one check, which is no normal move. None of their chats was ended.
fonsos_reported_elsewhere = { $computer ->
        [here] Several Fonsos of this computer were reported on another one at once.
        [unnamed] Several Fonsos of one computer were reported on another one at once.
       *[other] Several Fonsos of { $computer } were reported on another computer at once.
    }

# The text below the title of `fonsos_reported_elsewhere`.
fonsos_reported_elsewhere_more = That’s no normal move, so none of their chats was ended. Look at each one’s page to see where it runs. If one really moved, restart { -agent-coordination } after its move has finished.

# Second paragraph below `records_set_back`: these Fonsos joined after the time to which the records were set back, so their chats aren't known here.
fonsos_without_chat = { $fonsos } can’t answer, because they joined after that time. Retire them and hire them again.

# The persona's installation changed after the first yes, so the hire needs another one.
hire_again_approve = Hire { $name } although what the persona installs has changed?

# Why the question comes a second time.
hire_changed = What the persona installs changed after your first yes, so the hire waits for a new one.

# The question in a list; the page behind it has the facts.
hire_fonso = Hire a new Fonso named { $name }?

# The computer on which it will live.
hire_lives_on = The new Fonso lives on { $on }, the computer of the Fonso that proposes it.

# Its model.
hire_model = Model: { $model }.

# The persona of the proposed Fonso.
hire_persona = Persona: { $persona }.

# The program that its chat runs in.
hire_program = Program: { $program }.

# What the new Fonso is for; the Fonso's own words follow.
hire_purpose = Purpose:

# The folder in which its chat starts.
hire_starts_in = It starts in the folder { $folder }.

# The short word by which other Fonsos address it.
hire_tag = Tag: { $tag }.

# The same for the Fonso that leads a workspace.
hire_workspace_head = Hire a new workspace head named { $name }?

# What the module may do.
hook_answer_add = Can read the model’s answers and add text to them.

# What the module may do.
hook_answer_read = Can read the model’s answers.

# What the module may do.
hook_call_ask = Can ask you before a tool call runs.

# What the module may do.
hook_call_change = Can change a tool call before it runs.

# What the module may do. A tool call is one step of a Fonso, such as a command or a changed file.
hook_call_stop = Can stop a tool call before it runs.

# What the module may do.
hook_message_add = Can read your messages and add text to them.

# What the module may do.
hook_message_change = Can read your messages and change them before the model sees them.

# What the module may do.
hook_message_read = Can read your messages.

# Stands before a line that the last yes doesn't cover, on a card for more.
hook_new = New:

# The same with more than five tools; their names stand in a fact of the card.
hook_only_count = Only for { $count } tools.

# After one of the lines about tool calls or results: it holds for these tools only, at most five.
hook_only_tools = Only for { $tools }.

# After the person took the permission back, below the row on the Permissions page.
hook_removed_both = From now on, your Fonsos’ tool calls run without its check, and they see your messages and tool results without its changes.

# The same when the module only changed what the Fonsos see.
hook_removed_changes = From now on, your Fonsos see your messages and tool results without its changes.

# The same when the module only checked tool calls.
hook_removed_checks = From now on, your Fonsos’ tool calls run without its check.

# What the module may do.
hook_result_add = Can read what tools return and add text to it.

# What the module may do.
hook_result_change = Can read what tools return and change it before the model or a program sees it.

# What the module may do.
hook_result_read = Can read what tools return.

# Label of a list of more than five tool names, for the line that says `hook_only_count`.
hook_tools = { $what ->
        [call_stop] Tool calls that it can stop
        [call_ask] Tool calls that it can ask you about
        [call_change] Tool calls that it can change
        [result_change] Tools whose results it can read and change
        [result_add] Tools whose results it can read and add text to
       *[result_read] Tools whose results it can read
    }

# How far the yes goes. Always on the card.
hook_until_removed = This permission is for all your Fonsos on { $on } and for the work they hand out, until you revoke it on the Permissions page.

# What happens while the module isn't running.
hook_waits_calls = If it isn’t running, these tool calls don’t run.

# What happens while the module isn't running.
hook_waits_messages = If it isn’t running, your messages can’t be sent.

# What happens while the module isn't running.
hook_waits_results = If it isn’t running, the model doesn’t get what these tools return.

# An import ended, and nothing came over. `chats` is 0 when only memories and notes of projects were to come.
import_brought_nothing = { $chats ->
        [0] The memories and notes of your projects couldn’t be brought over.
        [1] The chat couldn’t be brought over.
       *[other] None of the { $chats } chats came over.
    }

# The text below the title of `import_brought_nothing`.
import_brought_nothing_more = { $again ->
        [yes] See in the import what stopped it, and try again.
       *[no] See in the import what stopped it.
    }

# Good news: an import ended, and everything came over. `chats` is 0 when only memories and notes of projects were brought over.
import_finished = { $computer ->
        [here] { $chats ->
            [0] The memories and notes of your projects are here.
            [1] The chat is here.
           *[other] All { $chats } chats are here.
        }
        [unnamed] { $chats ->
            [0] The memories and notes of your projects were brought over.
            [1] The chat was brought over.
           *[other] All { $chats } chats were brought over.
        }
       *[other] { $chats ->
            [0] The memories and notes of your projects are on { $computer } now.
            [1] The chat is on { $computer } now.
           *[other] All { $chats } chats are on { $computer } now.
        }
    }

# An import ended, and some of its chats didn't come over.
import_finished_in_part = { $ready } of { $chats } chats came over.

# The text below the title of `import_finished_in_part`.
import_finished_in_part_more = { $again ->
        [yes] See in the import what stopped the others, and try them again.
       *[no] See in the import what stopped the others.
    }

# The text below the title of `import_finished`.
import_finished_more = Every Fonso of these projects can use these memories and notes.

# Last sentence when at least one chat came over.
import_long_chats = A long chat can take a few minutes to show all its messages.

# How many projects' memories and notes didn't come over. Stands before the sentence that says where to see why.
import_projects_failed = { $projects ->
        [1] The memories and notes of one project couldn’t be brought over.
       *[other] The memories and notes of { $projects } projects couldn’t be brought over.
    }

# An import of nothing but memories and notes ended, and only some projects' came over.
import_projects_in_part = The memories and notes of { $ready } of { $projects } projects came over.

# An import ended. All chats came over, but the memories and notes of some projects didn't.
import_projects_missing = { $computer ->
        [here] { $chats ->
            [1] The chat is here, but not everything came along.
           *[other] All { $chats } chats are here, but not everything came along.
        }
        [unnamed] { $chats ->
            [1] The chat was brought over, but not everything came along.
           *[other] All { $chats } chats were brought over, but not everything came along.
        }
       *[other] { $chats ->
            [1] The chat is on { $computer } now, but not everything came along.
           *[other] All { $chats } chats are on { $computer } now, but not everything came along.
        }
    }

# Where the reasons are, after `import_projects_failed` or below `import_projects_in_part`.
import_see_why = { $again ->
        [yes] See in the import why, and try again there.
       *[no] See in the import why.
    }

# A persona that is installed.
install_persona = Persona { $name } { $version }:

# A persona that another one builds on, installed with it.
install_persona_needed = Persona { $name } { $version }, which another one builds on:

# A role for workers that is installed.
install_role = Role for workers { $name } { $version }:

# A skill that is installed.
install_skill = Skill { $name } { $version }:

# A message that was reported as not delivered did arrive.
message_delivered_late = Your message to { $fonso } did arrive after all.

# The text below the title of `message_delivered_late`.
message_delivered_late_more = { $to ->
        [missing] The other computer
        [unnamed] The other computer
       *[other] { $to }
    } accepted it in time, and { $computer ->
        [here] this computer
        [unnamed] the computer that passed it on
       *[other] { $computer }
    } only heard of it now. Don’t send it again.

# The person's message couldn't be passed on to the computer on which the Fonso lives. One of the three `message_not_delivered_…` texts stands below.
message_not_delivered = Your message didn’t reach { $fonso }.

# A message with a file can't be passed on to another computer yet.
message_not_delivered_file = { $fonso } lives on { $to ->
        [missing] another computer
        [unnamed] another computer
       *[other] { $to }
    }, and a message with a file can’t be passed on there yet. Send it in { $fonso }’s chat in Alfonso instead.

# The message is too long to be passed on to another computer.
message_not_delivered_long = { $fonso } lives on { $to ->
        [missing] another computer
        [unnamed] another computer
       *[other] { $to }
    }, and your message is too long to be passed on there. Split it, or send it in { $fonso }’s chat in Alfonso instead.

# The other computer wasn't reachable for days. The start of the message follows as its own paragraph.
message_not_delivered_offline = { $fonso } lives on { $to ->
        [missing] another computer
        [unnamed] another computer
       *[other] { $to }
    }, and that computer hasn’t been reachable for { $waited }. Send your message again once { $to ->
        [missing] that computer
        [unnamed] that computer
       *[other] { $to }
    } is on.

# Label of the module's name on the card.
module = Module

# Why an allowed module isn't used, below its row on the Permissions page.
module_answer_faulty = The module { $module } runs, but its description of what it does in chats is faulty. Another version of the module can change that.

# What holds while a card for more is open.
module_as_before_until_answer = Until you answer, { $module } does only what you allowed before.

# What that means for the chats when they don't need the module. Follows one of the reasons.
module_chats_go_on = Your chats go on without this module.

# What that means for the chats when they need the module. Follows one of the reasons.
module_chats_wait = New chats wait until that changes, or until you turn the module off or revoke its permission on the Permissions page. Chats that already run go on as they are.

# A row on the Permissions page: the person said no to the module.
module_denied = { $module } isn’t allowed to work in your chats.

# The same when an earlier yes still stands and the person said no to more.
module_denied_more = { $module } isn’t allowed to do more in your chats than you allowed before.

# Why an allowed module isn't used. `programs` are the ones that run the chats.
module_needs_newer = { $programs ->
        [broca] The module { $module } needs something that { -model-runner } can’t do. A newer version of { -model-runner } or of the module can change that.
        [thalamus] The module { $module } needs something that { -third-party-harnesses } can’t do. A newer version of { -third-party-harnesses } or of the module can change that.
       *[both] The module { $module } needs something that { -model-runner } and { -third-party-harnesses } can’t do. Newer versions of both or of the module can change that.
    }

# Why an allowed module isn't used.
module_not_answering = The module { $module } runs, but didn’t answer when a chat last asked what it does.

# Why an allowed module isn't used. `programs` are the ones that run the chats.
module_not_supported = { $programs ->
        [broca] { -model-runner } can’t work with modules like { $module }. An update of { -model-runner } can change that.
        [thalamus] { -third-party-harnesses } can’t work with modules like { $module }. An update of { -third-party-harnesses } can change that.
       *[both] { -model-runner } and { -third-party-harnesses } can’t work with modules like { $module }. An update of both can change that.
    }

# Why an allowed module isn't used. `programs` are the ones that run the chats.
module_program_too_old = { $programs ->
        [broca] What the module { $module } does in chats needs a newer version of { -model-runner }.
        [thalamus] What the module { $module } does in chats needs a newer version of { -third-party-harnesses }.
       *[both] What the module { $module } does in chats needs newer versions of { -model-runner } and { -third-party-harnesses }.
    }

# Why an allowed module isn't used.
module_refused_to_say = The module { $module } runs, but refused to say what it does in chats.

# What holds while the card is open.
module_unused_until_answer = Until you answer, { $module } isn’t used in any chat.

# A Fonso runs on the other computer, but that one hasn't confirmed within an hour that it has all of its data. The copy here stays.
move_unconfirmed = { $fonso }’s move to { $to ->
        [missing] another computer
        [unnamed] another computer
       *[other] { $to }
    } hasn’t finished.

# The text below the title of `move_unconfirmed`.
move_unconfirmed_more = It runs there, but that computer hasn’t confirmed yet that it has all the data. { $computer ->
        [here] The copy here stays as it is.
        [unnamed] The copy on the old computer stays as it is.
       *[other] The copy on { $computer } stays as it is.
    }

# Label of the path of the module's program.
program = Program

# The program that runs the chats of these Fonsos has taken no message for some time. The messages are kept.
program_takes_no_messages = Messages aren’t reaching { $module }.

# The text below the title of `program_takes_no_messages`.
program_takes_no_messages_more = { $fonsos } got none for { $stuck }. They wait and arrive once it works again.

# The folder of a project was taken out of it while chats worked there, and no other folder took its place.
project_folder_gone = Some chats have lost their project’s folder.

# The text below the title of `project_folder_gone`.
project_folder_gone_more = The folder { $folder } was taken out of its project, and no other folder took its place. The Fonsos and quick sessions that worked there wait. To let them go on, add this folder to the project again.

# An update was undone or a backup was put back, so what happened in between is missing in the records.
records_set_back = { -cortexkit }’s records are from an earlier time.

# The text below the title of `records_set_back`.
records_set_back_more = What happened between { $from } and { $to } is missing: messages may be lost or arrive twice, finished work may look open, and questions that you answered are open again.

# The question whether a hired Fonso is retired for good.
retire_fonso = Retire the hired Fonso { $fonso }?

# What a yes to retiring does.
retire_means = Retiring is permanent. The Fonso’s chat is deleted, its work stops and its questions close, so save what you still need from the chat first.

# This computer's copy of a shared room couldn't be rebuilt and is gone from this computer. The other computers keep theirs. `room_why` follows.
room_copy_removed = { $computer ->
        [here] This computer’s copy of room “{ $room }” was removed, because it couldn’t be rebuilt.
        [unnamed] A computer’s copy of room “{ $room }” was removed, because it couldn’t be rebuilt.
       *[other] { $computer }’s copy of room “{ $room }” was removed, because it couldn’t be rebuilt.
    }

# What the notice says once the trouble is over.
room_flows_again = Messages are flowing again.

# A shared room gets nothing from the other computers any more.
room_gets_nothing = { $computer ->
        [here] Room “{ $room }” gets no messages from your other computers any more.
        [unnamed] Room “{ $room }” on one computer gets no messages from your other computers any more.
       *[other] Room “{ $room }” on { $computer } gets no messages from your other computers any more.
    }

# Posts of a shared room wait, because it isn't known on which computer a member lives.
room_holds_posts = Room “{ $room }” holds messages back.

# The text below the title of `room_holds_posts`.
room_holds_posts_more = For ten minutes it couldn’t tell on which computer some of its members are. The messages go out as soon as it knows.

# A damaged shared room was cut off from the other computers and goes on here, whole.
room_only_here = { $computer ->
        [here] Room “{ $room }” lives only on this computer now, with all its history.
        [unnamed] Room “{ $room }” lives only on one computer now, with all its history.
       *[other] Room “{ $room }” lives only on { $computer } now, with all its history.
    }

# The text below the title of `room_only_here`.
room_only_here_more = Your other computers don’t get its new posts any more.

# The repair brought back only a part. `room_why` stands before the body's sentence.
room_partly_rebuilt = { $computer ->
        [here] This computer’s copy of room “{ $room }” was only partly rebuilt.
        [unnamed] A computer’s copy of room “{ $room }” was only partly rebuilt.
       *[other] { $computer }’s copy of room “{ $room }” was only partly rebuilt.
    }

# The text below the title of `room_partly_rebuilt`.
room_partly_rebuilt_more = { $computer ->
        [here] { $before ->
            [missing] Posts back here: { $back }. The others can’t be read on this computer any more.
           *[other] Posts back here: { $back } of { $before }. The others can’t be read on this computer any more.
        }
        [unnamed] { $before ->
            [missing] Posts back there: { $back }. The others can’t be read on that computer any more.
           *[other] Posts back there: { $back } of { $before }. The others can’t be read on that computer any more.
        }
       *[other] { $before ->
            [missing] Posts back on { $computer }: { $back }. The others can’t be read on { $computer } any more.
           *[other] Posts back on { $computer }: { $back } of { $before }. The others can’t be read on { $computer } any more.
        }
    }

# One message of a shared room can't be read, and the ones behind it wait.
room_paused_damaged = Room “{ $room }” is paused.

# The text below the title of `room_paused_damaged`.
room_paused_damaged_more = A message from another computer is damaged, and the ones after it wait.

# Stands before `room_why` when this computer's own posts were passed on first.
room_posts_carried = { $computer ->
        [here] The posts that only this computer had are with your other computers now.
        [unnamed] The posts that only that computer had are with your other computers now.
       *[other] The posts that only { $computer } had are with your other computers now.
    }

# This computer's copy of a shared room was damaged and is whole again.
room_rebuilt = { $computer ->
        [here] This computer’s copy of room “{ $room }” was rebuilt.
        [unnamed] A computer’s copy of room “{ $room }” was rebuilt.
       *[other] { $computer }’s copy of room “{ $room }” was rebuilt.
    }

# The text below the title of `room_rebuilt`.
room_rebuilt_more = It has all the posts that your computers share.

# The repair of this computer's copy failed and changed nothing. `room_why` stands before the body's sentence.
room_still_damaged = { $computer ->
        [here] This computer’s copy of room “{ $room }” is still damaged.
        [unnamed] A computer’s copy of room “{ $room }” is still damaged.
       *[other] { $computer }’s copy of room “{ $room }” is still damaged.
    }

# The text below the title of `room_still_damaged`.
room_still_damaged_more = { $computer ->
        [here] Its messages here are unchanged.
        [unnamed] Its messages there are unchanged.
       *[other] Its messages on { $computer } are unchanged.
    }

# Why the repair of a room's copy failed.
room_why = { $why ->
        [incomplete] The other computers no longer have all the messages that are needed for it.
        [gap] The shared history has a gap, or two computers have different versions of the same room.
        [unreadable] A message in the shared history couldn’t be opened or saved.
       *[not_received] The shared history arrived incomplete or unreadable.
    }

# This computer has no permission for the rooms that the computers share.
rooms_not_allowed = { $computer ->
        [here] This computer isn’t allowed into the rooms that your computers share.
        [unnamed] One of your computers isn’t allowed into the rooms that they share.
       *[other] { $computer } isn’t allowed into the rooms that your computers share.
    }

# The text below the title of `rooms_not_allowed`.
rooms_not_allowed_more = Its shared rooms get no messages from the others.

# The shared rooms know this computer under another identity, so they don't take part here.
rooms_paused_identity = { $computer ->
        [here] Rooms that your computers share are paused on this computer.
        [unnamed] Rooms that your computers share are paused on one computer.
       *[other] Rooms that your computers share are paused on { $computer }.
    }

# The text below the title of `rooms_paused_identity`.
rooms_paused_identity_more = { $computer ->
        [here] This computer’s identity isn’t the one that the rooms know.
        [unnamed] That computer’s identity isn’t the one that the rooms know.
       *[other] { $computer }’s identity isn’t the one that the rooms know.
    }

# The next post to send was written by another computer, so nothing goes out.
rooms_stuck = { $computer ->
        [here] Messages in shared rooms don’t leave this computer.
        [unnamed] Messages in shared rooms don’t leave one of your computers.
       *[other] Messages in shared rooms don’t leave { $computer }.
    }

# The text below the title of `rooms_stuck`.
rooms_stuck_more = The next one to send was written by another computer.

# The scripts that a skill brings along and that a Fonso may run.
runs_scripts = Can run these scripts: { $scripts }

# The next paid step can cost more than what a spend limit has left. It goes on by itself when there is room.
spend_limit_too_little_left = Your spending limit of { $limit } { $period ->
        [day] a day
        [month] a month
       *[other] each period
    } may not be enough for the next step.

# The text below the title of `spend_limit_too_little_left`.
spend_limit_too_little_left_more = { $covers ->
        [everything] It counts all paid work.
        [fonso] { $name ->
            [missing] It counts what one of your Fonsos spends.
           *[other] It counts what the Fonso { $name } spends.
        }
        [project] { $name ->
            [missing] It counts what one of your projects spends.
           *[other] It counts what the project { $name } spends.
        }
        [sign_in] { $name ->
            [missing] It counts what is spent through one of your sign-ins.
           *[other] It counts what is spent through the sign-in { $name }.
        }
       *[other] It counts a part of your paid work.
    } { $left } is left, and { $used } is used or held for running work. It goes on by itself when other work has finished, when you raise the limit, or when the limit resets ({ $resets }).

# A spend limit that the person set is used up, so paid work is refused until it resets.
spend_limit_used_up = Your spending limit of { $limit } { $period ->
        [day] a day
        [month] a month
       *[other] each period
    } is used up.

# The text below the title of `spend_limit_used_up`.
spend_limit_used_up_more = { $covers ->
        [everything] It counts all paid work.
        [fonso] { $name ->
            [missing] It counts what one of your Fonsos spends.
           *[other] It counts what the Fonso { $name } spends.
        }
        [project] { $name ->
            [missing] It counts what one of your projects spends.
           *[other] It counts what the project { $name } spends.
        }
        [sign_in] { $name ->
            [missing] It counts what is spent through one of your sign-ins.
           *[other] It counts what is spent through the sign-in { $name }.
        }
       *[other] It counts a part of your paid work.
    } { $used } is used or held for running work. Paid work is refused until you raise the limit or it resets ({ $resets }).

# The last error below `fonso_turns_fail` when the chat had grown too long for the model.
turn_too_long = The last request was about { $requested } tokens, more than the { $window } that the model takes.

# The same without the numbers.
turn_too_long_unknown = The last request was longer than the model takes.

# Work that a Fonso gave to a worker, to research or to an Athena review made no progress, and the Fonso didn't repair it after two alerts.
work_stuck = { $kind ->
        [worker] A worker of { $fonso } is stuck.
        [research] A research task of { $fonso } is stuck.
        [review] A review by several models for { $fonso } is stuck.
       *[other] Some work of { $fonso } is stuck.
    }

# The text below the title of `work_stuck`.
work_stuck_more = It made no progress for { $stuck }, and { $fonso } didn’t fix it after two alerts. Ask { $fonso } about it.

# The same when no single model is to blame: every model that this work may use is used up or busy.
work_waits_for_any_room = Work waits for room on a model.

# The text below the title of `work_waits_for_any_room`.
work_waits_for_any_room_more = { $count ->
        [1] One task has waited since { $since },
       *[other] { $count } tasks have waited since { $since },
    } because every model that this work may use is used up or busy. The next try is at { $next }, and the work goes on by itself.

# The only model that could do the waiting work needs a key that is paid per use, and the person hasn't said yet whether Fonsos may use it.
work_waits_for_paid_choice = Work waits for your decision about a pay-per-use key.

# The text below the title of `work_waits_for_paid_choice`. The page is in Alfonso; use its name there.
work_waits_for_paid_choice_more = The only model that could do it uses a key where you pay for each use. Decide on the page “Sign-ins & keys” whether Fonsos may use it. Without your yes, the work goes on waiting.

# Work and Fonsos wait because every account of their model is used up or busy. They go on by themselves.
work_waits_for_room = Work waits for room on { $model }.

# The text below the title of `work_waits_for_room`.
work_waits_for_room_more = { $count ->
        [1] One task has waited since { $since }.
       *[other] { $count } tasks have waited since { $since }.
    } The next try is at { $next }, and the work goes on by itself.

# A project's folder was moved. The folder in which a coding worker did its work isn't connected to the new place yet.
worker_folder_not_joined = A coding worker’s folder isn’t connected to its moved project.

# The text below the title of `worker_folder_not_joined`. The command at its end is typed as it is, so it stays in English.
worker_folder_not_joined_more = All its files are still in { $folder }. This is tried again every minute. To repair it yourself, open the project’s new folder in a terminal and run: git worktree repair

# Heading of a row on the Permissions page: the permission is about the person's chats.
your_chats = Your chats
