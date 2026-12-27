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
        [memory_left_behind] { $to } didn’t get the Fonso’s memory. Try again. If it stops there again, { $from } needs an update.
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

# The first message that starts a Fonso's chat was refused. It's tried again in an hour, or when the model or the folder changes.
fonso_chat_not_started = { $fonso }’s chat didn’t start.

# The text below the title of `fonso_chat_not_started`.
fonso_chat_not_started_more = Its waiting messages are kept. The next try is within an hour, or at once when you change its model or its project folder.

# The program that runs a Fonso's chat refused a message for good. The others are kept until that program restarts or the Fonso's setup changes.
fonso_chat_refuses_messages = { $fonso }’s chat refuses its messages.

# The text below the title of `fonso_chat_refuses_messages`.
fonso_chat_refuses_messages_more = { $waiting ->
        [1] The waiting message is kept.
       *[other] All { $waiting } waiting messages are kept.
    } The next try comes when the program that runs the chat restarts, or when you change { $fonso }’s setup.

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
import_finished_more = Every Fonso of these projects can use them.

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

# The program that runs the chats of these Fonsos has taken no message for some time. The messages are kept.
program_takes_no_messages = Messages aren’t reaching { $module }.

# The text below the title of `program_takes_no_messages`.
program_takes_no_messages_more = { $fonsos } got none for { $stuck }. They wait and arrive once it works again.

# An update was undone or a backup was put back, so what happened in between is missing in the records.
records_set_back = { -cortexkit }’s records are from an earlier time.

# The text below the title of `records_set_back`.
records_set_back_more = What happened between { $from } and { $to } is missing: messages may be lost or arrive twice, finished work may look open, and questions that you answered are open again.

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

# Work and Fonsos wait because every account of their model is used up or busy. They go on by themselves.
work_waits_for_room = Work waits for room on { $model }.

# The text below the title of `work_waits_for_room`.
work_waits_for_room_more = { $count ->
        [1] One task has waited since { $since }.
       *[other] { $count } tasks have waited since { $since }.
    } The next try is at { $next }, and the work goes on by itself.

