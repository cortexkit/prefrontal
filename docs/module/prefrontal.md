# Agent Coordination

Agent Coordination is the CortexKit module that runs your Fonsos and keeps their work in order. Its module id is `prefrontal`, and the program is `ck-prefrontal`, so you will also see it called Prefrontal. A Fonso is the long-lived AI partner you talk to: its identity, inbox, board and prompt last across sessions and restarts. When a Fonso hands a job to someone else, that someone is a worker: a mason edits code in its own git checkout, a sidekick reads code and documents to answer a question, an Athena panel is a group of models that reviews a question or a plan together, and a spec campaign is a series of panel rounds that turns an idea into a written specification. Prefrontal launches and tracks those workers, delivers everything that is meant for an agent, and passes the agents' questions and notices on to you. It runs no model itself and hosts no chat session: other modules do that, and Prefrontal tells them what each session should contain.

## What it does

Prefrontal does these jobs for you:

- **Delivers each agent's inbox.** Every result, answer, message from another agent, room post and notice for an agent goes into one inbox. The inbox is stored on disk, so each item is delivered once, even across restarts, and it is delivered to wherever the agent runs at that moment.
- **Holds deliveries when you ask it to.** When you turn on Do not disturb for an agent, only you get through: your messages and your answers. Everything else waits and arrives together when it ends, except the results of work that the agent starts meanwhile. An agent can also ask for quiet itself, for an hour at most; news about its delegated work still reaches it then. Sleep holds all of an agent's deliveries until you wake it or the end time you chose passes.
- **Runs delegated work.** Through the `work` tool a Fonso launches masons, each in its own git worktree (a separate checkout of the repository on its own branch), then reviews what the mason delivers and either merges it and settles the task, or sends it back. Prefrontal watches running workers and tells their Fonso when one looks stuck.
- **Runs sidekick, Athena and spec campaigns.** These read-only research, review and specification workers run the same way as masons, without a checkout of their own.
- **Carries asks to you.** When an agent needs your decision it files an ask, which reaches you in Alfonso, the CortexKit app, on your computer and on your phone. Prefrontal reminds you when an ask has waited a long time and delivers your answer back to the agent.
- **Keeps boards, rooms and reviews.** A board is an agent's own running record of what it is working on. A room is a shared conversation between agents, and rooms can be shared by your agents on several computers.
- **Sends notices and phone pushes.** Notices from agents and from Prefrontal itself appear in the apps. Phone pushes are sealed (encrypted for your phone) and handed to Connected Devices to send; Prefrontal never holds the push key.
- **Makes new Fonsos and brings your chats in.** You make a Fonso in Alfonso, or a Fonso proposes one and you decide. You can also import the chats you have in OpenCode or Pi, with what Magic Context remembers about them. Each imported chat goes on as a Fonso.
- **Runs quick sessions.** A quick session is a chat without a Fonso: it has no inbox, board or memory, and you delete it when you're done.
- **Composes each Fonso's system prompt.** Prefrontal keeps the persona catalog (the text that makes up a Fonso's prompt) and decides which tools, prompt text and context steps each session gets.
- **Takes part in agent moves and archives.** When a Fonso moves to another of your computers, Prefrontal exports its state on the old computer, then checks and imports it on the new one. When a Fonso is archived, Prefrontal exports its state and then removes its own copy.

Prefrontal does not own these jobs, and asks the module that does:

- AI Model Routing chooses the model and account for every session.
- Model Runner and Third-Party Harnesses run the sessions and call the models.
- Fonsos and Projects owns agent identity, projects and workspaces; Prefrontal keeps a copy.
- Agent Foundational Toolkit, Context and Memory Manager and other tool providers serve their own tools, such as edit, bash and search.
- Automations decides flow approvals, and Approvals shows tool-permission cards.

Alfonso reads agents, delegated work, asks, notices and rooms from Prefrontal, on your computer and on your phone. Fonsos and Projects calls it to move an agent; Connected Devices sends its phone pushes and carries the phone's requests to it.

## How to use it

You use Prefrontal through your Fonsos and Alfonso; it has no screen of its own.

**Hand work to a mason.** Ask your Fonso to have the change made. It launches a mason with the `work` tool, and Prefrontal cuts a new worker checkout from the project's last commit (uncommitted changes in your own checkout are not included; the launch reply names them). When the mason delivers, your Fonso reviews the change and either merges it and settles the task, or sends it back. You can follow running and finished work in Alfonso. The mason's commits carry the name and address that Git has for this project. If Git has none on this computer, they say "Alfonso worker"; Git's own settings stay as they are.

**Answer an ask.** When an agent needs your decision, the ask appears in Alfonso and, if you have paired a phone, as a push there. Answer it in either place; the answer goes into the agent's inbox. If an ask waits three hours (see `/notices/decision_wait_minutes`), Prefrontal reminds you. How long an agent waits before going ahead on its own is set by `/autonomy`.

**Pause a Fonso.** Use do-not-disturb or Sleep for that Fonso in Alfonso. With Do not disturb only you get through; Sleep holds everything until you wake it or its end time passes. A Sleep with no end time can only be set in Alfonso, not by an agent.

If you take back the approval of a folder, the Fonsos that work there get no more messages from automations, workers and other Fonsos until you approve it again.

**Start a quick session.** Pick a persona and a model in Alfonso and write your first message. Without a project the session works in a new empty folder of its own, which is deleted with it unless another session or project uses it by then, or in a folder you pick, which stays untouched when you delete the session.

**Rename a quick session.** The app calls `session.rename` on the computer that owns the session. Use a single line of up to 120 characters, or pass `null` to go back to the automatic title from the first message. The reply carries the updated `session.list` row under `result.session`; a changed title also sends a `session.watch` notice. Repeating a successful request with the same `request_key` changes nothing and returns the current row, even if the title changed again in the meantime. After `session.delete` it returns `session_unknown`.

**Limit how many masons run at once.** Set `/workers/max_running`, for example `{ "workers": { "max_running": 3 } }` in a project's `.cortexkit/prefrontal.jsonc`. Extra launches wait in a queue and start by themselves.

**Prepare worker checkouts.** If your project needs more than a dependency install before a worker can build it, list the commands in `/worktrees/prepare`, for example `{ "worktrees": { "prepare": ["bun install --frozen-lockfile", "bun run build"] } }`.

**Let agents run builds on a build server.** Set `{ "remote_exec": { "enabled": true } }` in your user file. Agents then get the `runon` option on `bash` and can send builds and tests to Remote Builds. A project can turn this off for itself.

**Move a project's folder.** Move the folder, then tell Alfonso where it is now (this needs an Alfonso that offers it). Prefrontal first checks that every chat of the project can follow: no worker, lookup or review may be running there, and each chat's program must support it. Then it holds the chats for a moment and continues them in the new folder. Until that is done, nothing new starts in the project. Files in the folder are never moved or changed by Prefrontal, except for the Git links of worker checkouts.

**Move a Fonso to another computer.** Start the move in Alfonso. While the Fonso moves, Prefrontal holds its deliveries and then delivers them on the new computer. A Fonso of a project without a folder keeps its own files in a private folder; they come along, and an archive holds them, too. A copy stays on the old computer. If a file can't come along, or the other computer still has a Prefrontal older than 0.1.10, a notice names what is missing and where it is. When you retire such a Fonso, its files aren't deleted either, and a notice says where they are.

**Check your settings file.** Run `ck-prefrontal --check-config` to check the user settings file and get a fix for each problem.

## Features

Most of Prefrontal works the same on macOS, Linux and Windows. These parts differ:

**macOS**

- When an ask's waiting time runs out, Prefrontal checks whether you have used the keyboard or mouse in the last 90 seconds. If you have, the agent keeps waiting, because you are at the computer and can answer. Prefrontal reads this idle time from the system; it reads nothing else about your input.
- Worker checkouts get their untracked inputs, such as `node_modules`, as copy-on-write clones on APFS, which take almost no extra disk space.
- The optional Rust compiler limit uses a wrapper that Prefrontal signs locally so macOS can run it.
- Stall notices include evidence about the stuck process: how much of the processor it uses, how long it has run, whether it has child processes and whether it has written output in the last 10 minutes.

**Linux**

- Folders such as `.venv` are cloned copy-on-write on file systems that support it, such as Btrfs and XFS; elsewhere files are copied. `node_modules` isn't cloned: a checkout gets the packages of a finished worker, if they fit, or its own install from the lockfile.
- The shared compile limit and stall evidence work as on macOS.
- When an ask's waiting time runs out, the agent keeps waiting while Alfonso reports that you are at a computer, for up to 30 minutes. Prefrontal doesn't read the idle time itself, so with Alfonso closed the ask goes ahead as its autonomy setting allows.

**Windows**

- Untracked inputs are always copied in full; there are no copy-on-write clones. For `node_modules`, a checkout gets the packages of a finished worker, if they fit, or its own install from the lockfile.
- The shared compile limit is kept by a native launcher. Its slot files need the `LOCALAPPDATA` variable.
- Prefrontal can't read the details of worker processes, so stall notices carry less evidence.
- Whether you are at the computer when an ask's waiting time runs out comes from Alfonso, as on Linux.

**Shared rooms across computers.** Once your computers are in one account, the rooms you make are shared by all of them: each new room and its posts go over your own message hub, sealed so that only your computers can read them, and each computer keeps its own copy in order. Making a room needs that hub, also with a single computer; `ck hub status` shows whether it's there and what is missing. A board isn't copied: it stays on the computer the agent runs on and moves with it. Your other computers in the account can read it there, and the agent's delegated work and open questions with it.

## Security

**What it can reach.** Prefrontal reads and writes its own store, the repositories of your registered projects (to make, prepare, inspect and clean up worker checkouts), the settings files listed under Settings, and skills: the ones in a project's `.agents/skills/` and in your own `~/.agents/skills/` (and `.cortexkit/skills/` in both places, an older location). It places the skills you install from the Catalog or from GitHub in `~/.agents/skills/`. It reads the chats that the CortexKit runners keep for your Fonsos and their workers, through those runners. It runs the preparation commands for worker checkouts: the ones you list in `/worktrees/prepare`, or the install command it detects from the repository's lockfile. It talks to other CortexKit modules through the CortexKit service and the CortexKit message bus on your computer. It runs no model and calls no model provider; the model runners do that.

**What it stores and where.** Its main store is one SQLite file, `store.db`, in its data folder:

- macOS and Linux: `~/.local/share/cortexkit/prefrontal/`, or `$XDG_DATA_HOME/cortexkit/prefrontal/` when that variable is set.
- Windows: `%LOCALAPPDATA%\cortexkit\prefrontal\` (falling back to `%USERPROFILE%\AppData\Local\cortexkit\prefrontal\`), or under `XDG_DATA_HOME` when that is set.

Beside it lies `archive.db`. The large texts of finished delegated work move there about ten minutes after a task ends: the instructions the worker got, the record of its run, the record of how its model was chosen, and the internal documents it delivered. The instructions, the run record and the record of the model choice are deleted with the worker's chat; delivered documents stay.

**To delete everything Prefrontal stores,** stop CortexKit and delete these:

- The data folder.
- The folder `alfonso` beside it, with worker checkouts and some reports.
- In each project, `.cortexkit/prefrontal/` (briefs, plans, and the reports of reviews and spec campaigns) and `.cortexkit/sidekick-answers/` (full lookup answers).
- In `~/.agents/skills/`, the skills you no longer want.

The chats belong to the model runners. Their pages say where they lie.

The store holds agents' inboxes, asks and your answers, notices, boards, rooms, records of delegated work, persona revisions and the prompt material served to sessions, and the request and reply bodies of finished model calls until their retention period ends. Artifacts and attachments are kept as files in the `artifacts` and `attachments` folders of the same data folder. Worker checkouts live under `/worktrees/root`, by default `~/.local/share/cortexkit/alfonso/worktrees/`.

**How long it keeps things.** Model runners keep the chat of finished masons, Athena work and sidekicks for 30 days each by default (`/session_retention`). Prefrontal keeps the request and reply bodies of finished reviews and spec campaigns for 7 days after they end, or 14 days when later work still builds on them; wake-up history and finished inbox items for 30 days; the tool list and prompt text a worker was started with for 30 days after its task ends; served prompt material for 14 days; and old persona revisions for 90 days. The full instructions and run records of finished workers are deleted with their chats, after 30 days by default. The rest of the record of delegated work isn't deleted by age: titles, results, reviews, scores, cost and delivered documents. Your answered questions and room posts aren't deleted either; a worker's answered questions to its Fonso are deleted 30 days after they close. A finished worker's checkout is kept for 12 hours for review, or 1 hour after its last activity when it isn't waiting for review, and its build output is deleted when the task finishes.

When an agent or an automation asks Prefrontal for its self-diagnosis, it looks through the tool results in those chats for ones that were shown to a model as raw data. It keeps the first 200 characters of each one it finds for up to seven days, and shows one per tool in the diagnosis.

**Worker checkouts.** Each mason works in its own git worktree, and Prefrontal hardens it so the mason can't publish your code:

- A `pre-push` hook refuses every push, and every remote's push address is replaced with one that can't be used.
- Git credential helpers are switched off in the checkout.
- The checkout's hooks run through a hooks folder Prefrontal manages, which passes through your repository's own hooks; automatic git maintenance is switched off so it doesn't run against your main repository.
- Your Fonso, not the mason, merges the mason's branch after review.

These are git-level guards. Someone deliberately pushing to an explicit address with hooks skipped could get past them; stopping that needs operating-system isolation, such as the sandbox of the Agent Foundational Toolkit.

**Who may call it.** Alfonso on your phone, and Alfonso on another computer, reach Prefrontal only through Connected Devices, which vouches for each paired device. Both can also read files on this computer, read-only and up to 64 MiB each, so you can open a file an agent links to. This read acts as you: it isn't limited to your projects. Refused are the places where CortexKit keeps credentials, keys and pairing secrets, and the usual places and file types of others: `.ssh`, `.gnupg`, keychains, OpenCode's sign-in file, and files ending in `.pem`, `.key` or `.p8`. Sign-in files of other programs can be read. Agents and other modules can't read files this way, and only a paired phone may acknowledge push keys. Alfonso on this computer can read and send only when the CortexKit service confirms that it's the real Alfonso. A build you made yourself must first be trusted with `ck app trust`. Requests that widen what agents may do still need a confirmation step, whoever sends them.

**Modules from others in your chats.** A module can check your messages and your Fonsos' tool calls, change them, or change the results that a model gets. CortexKit's own memory module does this. A module that isn't CortexKit's own is in no chat until you allow it on a card, which names what it wants to do. You can take the permission back at any time under Computers in Alfonso. The checks also apply to the tool calls of the code programs that a Fonso writes. A check that hides a secret in a tool's result keeps it from the model and out of the chat, not off the computer: the tool may already have written its output to its own files.

**What it asks your approval for.** Agents ask you before acting, as `/autonomy` decides. Source code leaves the computer for a build server only when your user settings turn on `/remote_exec/enabled`; from then on, every new worker checkout is copied there, as described below. Agents use your other computers' tools only when your user settings turn on `/remote_tools/enabled`; a project can't turn either on by itself. Tool-permission cards belong to Approvals, and flow approvals to Automations.

**What it sends off the computer.**

- Builds on a build server (when switched on): Prefrontal has Remote Builds copy each new worker checkout right away, before the worker runs anything, so that the first build can start sooner. The copy includes the neighbouring repositories the project builds against and the ignored files its `.worktreeinclude` lists, which can be credential files such as `.env`.
- Skills from GitHub: Prefrontal downloads a skill you install from its public repository. GitHub sees the request, and nothing of yours is sent. This download and the skill search below use the proxy and the certificates that this computer is set up with.
- Your project's Git remote: starting a spec campaign fetches the project's upstream branch, with the Git credentials you already use. Prefrontal never pushes on its own.
- Phone pushes: the content is sealed for your phone before Prefrontal hands it to Connected Devices; the push service sees only routing details such as the target phone, the kind of push and its urgency. Prefrontal never holds the push service's key.
- Shared rooms: each room record is sealed with your computers' shared vault key; only identifiers and sequence numbers stay readable.
- Inbox items for an agent that runs on another of your computers travel over the CortexKit message bus between your computers. Prefrontal doesn't add its own sealing to these items.
- Agent moves: the moving Fonso's state is exported and carried to the other computer by Backup and Restore.
- Skill ranking: by default, the Local AI Engine compares skill text and search queries on this computer, and nothing is sent. Only if you set `/knowhow/provider` to `openai-compatible` do they go to the service you configure. A project can keep its skills out of that with `/knowhow/semantic_ranking`.

**Known limits.**

- The git guards on worker checkouts can be bypassed on purpose, as described above.
- On Windows, stall notices can't include process details.
- A Fonso can change its harness between OpenCode 2 and Claude Code, and from either of them to Antigravity, and takes its whole chat along. From OpenCode 2 it can also change to Model Runner. There is no way back from Antigravity or Model Runner yet, and changing to or from Pi isn't offered.
- Alfonso on a paired phone or computer can read any file you can read on this computer, apart from the places named under "Who may call it".
- A registered project's own `.cortexkit/prefrontal.jsonc` is trusted like its build scripts. Prefrontal runs preparation commands only when the checkout starts from a commit contained in the main checkout's HEAD, the default or a listed release branch or its upstream, or another local non-worker branch. The file can list those commands (`/worktrees/prepare`) and decide how long an agent waits for your answer (`/autonomy`). Read that file before you register a repository from somebody else. A Fonso or a program can change it later: with Settings protection on, workers keep using the settings that you approved last, and `ck config status` names the file whose change waits. With it off, the change applies at once.

## Settings

You can change Prefrontal's settings on the Settings screen of Alfonso, or by editing a `prefrontal.jsonc` file. There are three file layers:

- **User:** `~/.config/cortexkit/prefrontal.jsonc`, or `$XDG_CONFIG_HOME/cortexkit/prefrontal.jsonc` when that variable is set. On Windows the file sits under `%APPDATA%\cortexkit\` unless `XDG_CONFIG_HOME` is set.
- **Workspace:** `.cortexkit/prefrontal.jsonc` in a registered workspace's root folder.
- **Project:** `.cortexkit/prefrontal.jsonc` in a registered project's root folder.

Values are applied in this order: built-in defaults, then user, then workspace, then project, so the project file wins. Objects merge key by key; a list replaces the inherited list whole, and an explicit empty list `[]` clears it. A key you leave out inherits the value from the layer below. Each setting below says which layers may set it; a value in any other layer isn't used. A few switches only move one way: a permission only the user layer can grant can only be turned off by a workspace or project.

The settings are checked against a closed schema. An unknown key, a wrong type or a value out of bounds refuses the whole file it is in. A project that already had good settings keeps using them until the file is fixed; a project with no good settings yet refuses requests that need them. To check the user file and get a specific fix for each problem, run `ck-prefrontal --check-config`; it doesn't change the file.

Settings apply without a module restart. Some live settings take effect at a natural boundary, such as the next worker launch or a Fonso's next prompt rebuild; their entries say so.

### `/$schema`

The address of the JSON schema your editor uses to check and complete the file. Prefrontal ignores it.

Type: string. Default: not set. Layers: user. Applies: live.

### `/athena`

Settings for Athena consultations and spec campaigns. Which models sit on a panel is decided by AI Model Routing, not here.

Type: object. Layers: user, workspace, project. Applies: live.

### `/athena/rigor`

Limits on how thorough a spec campaign's work plan may be.

Type: object. Default: `{"user_ceiling": "r2"}`. Layers: user, workspace, project. Applies: live.

### `/athena/rigor/user_ceiling`

The highest rigor a spec campaign's work plan may use. With `r1` the plan holds only the implementation tasks. With `r2` it also gets a check after each implementation slice that audits that slice's merged change. With `r3` it also gets a final audit of the whole finished campaign before it closes. When a campaign is judged to need more rigor than this, it is lowered to this ceiling, not refused.

Type: one of `r1`, `r2`, `r3`. Default: `r2`. Layers: user, workspace, project. Applies: live.

### `/autonomy`

Choose when a Fonso may use a default decision if you don't answer. A higher level allows a shorter wait for decisions that are easy to undo. Actions marked as potentially damaging always wait for your answer, even at 1.

Type: object. Layers: user, workspace, project. Applies: live.

### `/autonomy/level`

Choose a number or start from one of these values:

- **Always wait (0):** The Fonso needs your answer.
- **Checkpoint (0.4):** The Fonso may use the default after a wait of up to 30 minutes for decisions that are easy to undo. Other decisions still need your answer.
- **Hands off (0.9):** The Fonso may use the default immediately for the easiest decisions to undo. Other decisions have a waiting period or need your answer.

The Fonso's own setting takes precedence over the project setting, then the workspace setting, then your general setting. Choosing **Inherit** removes the Fonso's override. Choosing **0** makes it wait even when the project allows it to proceed.

Type: number from 0 to 1. Default: 0. Layers: user, workspace, project. Applies to new questions.

### `/cache`

Whether model runners keep a Fonso's prompt cache warm while it is idle, so its next turn doesn't pay to rebuild the cache. The most specific layer's `cache` object is used. An invalid cache setting refuses the update instead of falling back to a broader layer. A change applies from the Fonso's next run. Runners that don't support a cache policy keep their own behaviour.

Type: object. Layers: user, workspace, project. Applies: live.

### `/cache/keep_warm`

- `off`: never keep the cache warm.
- `hours`: keep it warm only inside the daily `hours` window.
- `always`: keep it warm up to the runner's own limit.
- `auto`: keep it warm while that costs less than rebuilding the cache, then stop.

Type: one of `off`, `hours`, `always`, `auto`. Default: not set (`auto`). Layers: user, workspace, project. Applies: live.

### `/cache/hours`

The daily window for `hours` mode. It is required in `hours` mode and ignored in the other modes, so a project can choose `off` while inheriting a window.

Type: object with `from`, `to` and `tz`, all required. Default: not set. Layers: user, workspace, project. Applies: live.

### `/cache/hours/from`

Start of the warming window, `HH:MM` in the window's time zone.

Type: string `HH:MM` (00:00 to 23:59). Default: not set. Layers: user, workspace, project. Applies: live.

### `/cache/hours/to`

End of the warming window, `HH:MM`. It must differ from `from` and may cross midnight.

Type: string `HH:MM` (00:00 to 23:59). Default: not set. Layers: user, workspace, project. Applies: live.

### `/cache/hours/tz`

The window's time zone as an IANA name, for example `UTC`.

Type: string. Default: not set. Layers: user, workspace, project. Applies: live.

### `/attachments`

Limits on files attached to messages.

Type: object. Layers: user. Applies: live.

### `/attachments/max_mb`

The largest file you can upload from your phone. Default 20.

Type: number above 0, in MB of 1,048,576 bytes. Default: `20`. Layers: user. Applies: live.

### `/artifacts`

Limits on artifacts, the files agents and workers save for later, such as reports and saved answers.

Type: object. Layers: user. Applies: live.

### `/artifacts/max_mb`

The largest file a Fonso can share as an artifact or picture. Default 1,024.

Type: number above 0, in MB of 1,048,576 bytes. Default: `1024`. Layers: user. Applies: live.

### `/worktrees`

Where and how worker checkouts are made, prepared, pre-warmed and cleaned up. A worker checkout is a git worktree: a separate working folder of your repository on the worker's own branch.

Type: object. Layers: user, workspace, project. Applies: live.

### `/worktrees/root`

The folder that holds worker checkouts. A relative path is taken from the project's root; `auto` uses the default.

Type: string. Default: not set (`~/.local/share/cortexkit/alfonso/worktrees`, or under `$XDG_DATA_HOME` when that is set; on Windows under `%LOCALAPPDATA%`). Layers: user. Applies: live, for new checkouts.

### `/worktrees/review_grace_hours`

How long a worker's checkout stays after it delivers, so the Fonso can review it. Default 12.

Type: number, 0 or more. Default: `12`. Layers: user. Applies: live.

### `/worktrees/prepare`

Shell commands that prepare each new worker checkout before the worker starts, run in order inside the checkout, for example `["bun install --frozen-lockfile", "bun run build"]`. An empty list `[]` skips preparation, including commands inherited from a lower layer. When the key is absent, Prefrontal picks the install command from the repository's lockfile (Bun, pnpm, Yarn or npm) and runs the root build script when workspace packages point into `dist`; a Cargo-only repository gets no upfront build. Preparation has ten minutes, including any wait for a compile slot. If a command fails, the launch stops with `worktree_prepare_failed`, except a failing build step: then the worker starts anyway and its brief names the failure.

The commands you list also run if the install of the Node packages failed (see `/worktrees/hydrate/enabled`). A failing command then doesn't stop the launch: the commands after it don't run, and the brief names the failure. If the packages were copied from your main checkout, a command that only repeats the install is left out. The detected build runs only if there are packages.

Type: list of non-blank strings. Default: not set (detected from the repository). Layers: user, workspace, project. Applies: live, for new checkouts.

### `/worktrees/pool`

A pool of pre-warmed worker checkouts, kept ready so a launch doesn't wait for a checkout to be made and prepared.

Type: object. Layers: user. Applies: live.

### `/worktrees/pool/size`

How many worker checkouts are prepared in advance, so a worker starts faster. 0 turns this off. Default 0.

Type: integer, 0 or more. Default: `0` (no pool). Layers: user. Applies: live.

### `/worktrees/hydrate`

Copying local inputs that git doesn't track, such as installed dependencies, from your main checkout into each new worker checkout.

Type: object. Layers: user, workspace, project. Applies: live.

### `/worktrees/hydrate/enabled`

Gives each new worker checkout its Node packages, copies of folders like `.venv`, and the files your repository's `.worktreeinclude` lists. On disks without fast copies this takes time and space for every worker. On by default; can be set per project.

For `node_modules`, a checkout gets the packages of a finished worker, if the lockfile, the `package.json` files and the package manager are the same. Otherwise it gets a clone of an install that Prefrontal has checked (on macOS), or a fresh install from the lockfile. Prefrontal keeps at most two sets of finished workers' packages per project, each for at most three days, and none while less than 60 GB of the disk are free. If that install fails, for example because the computer is offline, it gets a copy of the packages in your main checkout, if the lockfile and the `package.json` files are the same. Nobody checked these packages against the lockfile, and the worker's brief says so. The copy is the worker's own: its changes don't reach your main checkout. An empty `/worktrees/prepare` list turns the install off, and with it the copy.

Type: boolean. Default: `true`. Layers: user, workspace, project. Applies: live.

### `/worktrees/cleanup`

When finished worker checkouts and their build output are removed.

Type: object. Layers: user. Applies: live.

### `/worktrees/cleanup/inactive_minutes`

How long the checkout of a stopped worker that delivered nothing stays. Its branch is kept. Default 60.

Type: number, 0 or more. Default: `60`. Layers: user. Applies: live.

### `/worktrees/cleanup/build_output`

Deleting the build output of finished tasks (such as `target`, `node_modules` and `dist`), which can be regenerated, to free disk space. Up to two sets of `node_modules` per project are kept for the next workers instead, as `/worktrees/hydrate/enabled` says. Cleanup runs one pass at a time; each pass stops at its checkout or time limit and the next pass carries on.

Type: object. Layers: user. Applies: live.

### `/worktrees/cleanup/build_output/enabled`

Turns build-output cleanup on. With `false`, all build output stays in place.

Type: boolean. Default: `true`. Layers: user. Applies: live.

### `/release_branches`

Local branches that count as shipped when Prefrontal checks for work that was settled but never shipped. A settled commit counts as shipped when it is in the default branch, a listed release branch, or the last-fetched upstream of either. Names are literal local branch names, not full refs or patterns. Prefrontal only reads local refs and never fetches. The check waits 12 hours after settling before it reports unshipped work.

Type: list of branch names (no `*`, `?` or `[`). Default: not set (default branch only). Layers: project. Applies: live.

### `/knowhow`

How the `knowhow` tool ranks skills (saved how-to instructions) when an agent searches them: by matching words, plus ranking by meaning when a ranking provider is set. Skills are turned into vectors the first time a search needs them, so the first search after a skill changes may rank by words alone while the vectors fill. If the provider can't be reached, searches use word matching and prefrontal's log says why, once per cause.

The search also names skills and automations of the online Catalog that aren't installed on this computer. A Fonso can ask to install one, and you approve it on a card.

Type: object. Layers: user, project. Applies: live.

### `/knowhow/provider`

Where the ranking vectors come from: `synapse` uses the Local AI Engine on this computer; `openai-compatible` uses an embeddings service you choose, which may charge you; `off` uses word matching only.

Type: one of `synapse`, `openai-compatible`, `off`. Default: `synapse`. Layers: user. Applies: live.

### `/knowhow/endpoint`

The embeddings URL for the `openai-compatible` provider. It must be an `http` or `https` URL with a host and no user name, password or fragment.

Type: string (URL). Default: not set. Layers: user. Applies: live.

### `/knowhow/model`

The embedding model name sent to that endpoint.

Type: non-blank string. Default: not set. Layers: user. Applies: live.

### `/knowhow/api_key`

Where the endpoint's API key is kept: a reference into the Credential Vault, shaped `{"vault_ref": "apikey:<name>"}`. Never put the key itself in settings. Prefrontal fetches the key from the vault only when it calls the endpoint.

Type: credential reference object. Default: not set. Layers: user. Applies: live.

### `/knowhow/max_input_tokens`

The most tokens the endpoint accepts in one input; a longer skill is cut to fit. It is required for the `openai-compatible` provider.

Type: integer, 1 or more. Default: not set. Layers: user. Applies: live.

### `/knowhow/semantic_ranking`

Set to `false` in a project's file to keep that project's skills on word matching, so they are never sent to a ranking provider. A project can only turn ranking off, not on.

Type: boolean. Default: `true`. Layers: project. Applies: live.

### `/remote_tools`

Running tools on your other computers.

Type: object. Layers: user, project. Applies: live.

### `/remote_tools/enabled`

Lets your Fonsos run tools that their provider marks as remote-capable on another computer paired through Connected Devices. An enabled Fonso gets a `machines` tool that lists your paired computers, and a marked tool takes an optional `machine` argument. Only the user layer can turn this on; a project can turn it off. Fonsos pick up a change at their next prompt rebuild. Workers never get this.

Type: boolean. Default: `false`. Layers: user, project. Applies: live.

### `/remote_exec`

Running build and test commands on a build server through Remote Builds, using the `runon` option of the Agent Foundational Toolkit's `bash` tool.

Type: object. Layers: user, workspace, project. Applies: live.

### `/remote_exec/enabled`

Allow coding workers to run builds and tests on a build server. Each new worker checkout is copied there as soon as it is made, together with the neighbouring repositories it builds against and the files its `.worktreeinclude` lists. Only your general settings can grant this permission. A workspace or project can turn it off. A change applies to new workers, not to running workers or to commands a Fonso runs directly.

Type: boolean. Default: not set (off). Layers: user, workspace, project. Applies: live.

### `/remote_exec/default_demand`

The build-server requirement used when a `runon` call names none, for example `linux`. It never makes an ordinary local command remote.

Type: non-blank string. Default: not set. Layers: user, workspace, project. Applies: live.

### `/workers`

Limits and timings for workers.

Type: object. Layers: user, workspace, project. Applies: live.

### `/workers/max_depth`

How deeply workers may launch workers of their own. A Fonso's worker is depth 1.

Type: integer, 1 or more. Default: `3`. Layers: user. Applies: live.

### `/workers/stall`

When Prefrontal tells a Fonso that one of its workers looks stuck. Prefrontal checks running workers once a minute and sends one notice per stall, with evidence; it never stops a process or cancels a task because of these notices. Stall notices are held during quiet hours. A value outside its range is logged and the default kept.

Type: object. Layers: user, workspace, project. Applies: live.

### `/workers/stall/tool_call_minutes`

How long one tool call may run, in minutes, before a stall notice. A compile that is waiting for a compile slot doesn't count.

Type: integer from 1 to 10080. Default: `30`. Layers: user, workspace, project. Applies: live.

### `/workers/stall/no_progress_minutes`

How long a worker with a checkout may go without a commit or a file change, in minutes, before a stall notice.

Type: integer from 1 to 10080. Default: `120`. Layers: user, workspace, project. Applies: live.

### `/workers/stall/renotify_minutes`

The shortest time, in minutes, between two notices about the same stall.

Type: integer from 1 to 10080. Default: `120`. Layers: user, workspace, project. Applies: live.

### `/workers/max_running`

The most masons that may run at once in a project. Extra launches wait in a queue and start, in order, when a slot frees; `work list` shows them as `queued: project cap N reached`. Set it in the user file as a default for every project, or in a project file to change it for that project. Only masons count; sidekick, Athena and spec campaign workers don't. Lowering it doesn't stop masons already running.

Type: integer, 1 or more. Default: not set (no limit). Layers: user, workspace, project. Applies: live.

### `/workers/compaction`

Coding workers can shorten a long conversation and retrieve earlier details when both the runner and Magic Context support it. Changing this setting does not switch an existing conversation into or out of this mode.

Type: boolean. Default: `true`. Layers: user, workspace, project. Applies to new coding workers.

### `/workers/build_jobs`

Development only, hidden from Settings. Limits simultaneous Rust compilations across worker checkouts on this computer. Zero disables the limit.

Type: integer from 0 to 1024. Default: off. Layers: user. Applies: live.

### `/workers/test_threads`

Development only, hidden from Settings. Sets Rust test threads per worker, capped at 256. Zero or omission leaves the runner unchanged unless a compiler limit is set. In that case the default is two thirds of the slots, rounded down, with a minimum of one. Explicit command or environment values take precedence.

Type: integer from 0 to 1024. Default: off without a compiler limit. Layers: user. Applies: live.

### `/session_retention`

How many days model runners keep the chat of finished delegated work, so you can still read it afterwards, by kind of work. A runner never keeps a chat longer than its own limit. A change applies to chats that start after it, on runners that support it.

Type: object. Layers: user, workspace, project. Applies: live.

### `/session_retention/masons`

How many days a finished worker's chat, instructions and run record are kept. 0 deletes them soon after the work is settled.

Type: integer from 0 to 3650. Default: `30`. Layers: user, workspace, project. Applies: live.

### `/session_retention/athena`

Days to keep the chats of Athena reviews, spec campaign panels and evidence gathering. `0` keeps none.

Type: integer from 0 to 3650. Default: `30`. Layers: user, workspace, project. Applies: live.

### `/session_retention/sidekicks`

Days to keep a finished sidekick's chats. `0` keeps none.

Type: integer from 0 to 3650. Default: `30`. Layers: user, workspace, project. Applies: live.

### `/notices`

Notices Prefrontal sends you.

Type: object. Layers: user, workspace, project. Applies: live.

### `/notices/decision_wait_minutes`

How long, in minutes, an agent's question to you may go unanswered before Prefrontal reminds you that the agent is still waiting. `0` reminds you on the next check. Read from the user file only.

Type: integer, 0 or more. Default: `180` (3 hours). Layers: user. Applies: live.

### `/notices/quiet_hours`

A daily window during which Prefrontal holds routine activity for projects that use this setting: the countdowns that let an agent go ahead after you stay silent on an ask, and notices that a worker looks stuck. Times are on the computer's own clock and time zone. If `start` and `end` are equal, nothing is held.

Type: object with `start` and `end`, both required. Default: not set (no quiet hours). Layers: user, workspace, project. Applies: live.

### `/notices/quiet_hours/start`

Between these times, worker notices and question reminders wait until the end. The times are this computer's local time, as HH:MM.

Type: string `HH:MM`. Default: not set. Layers: user, workspace, project. Applies: live.

### `/notices/quiet_hours/end`

Between these times, worker notices and question reminders wait until the end. The times are this computer's local time, as HH:MM.

Type: string `HH:MM`. Default: not set. Layers: user, workspace, project. Applies: live.

### `/plans`

When a change to a Fonso's tools or instructions reaches a chat that is already running.

Type: object. Layers: user. Applies: live.

### `/plans/apply_at_next_view`

A change waits until the chat's prompt cache is rebuilt anyway, which costs nothing. With this on, a change that has waited the hours below applies the next time the chat is shortened. Turn it off to always wait for the rebuild, which can take days.

Type: boolean. Default: `true`. Layers: user. Applies: live.

### `/plans/apply_at_next_view_after_hours`

How many hours a change waits before it may apply at the next shortening. `0` applies it at the next one. The delay alone never shortens a chat.

Type: number, at least 0. Default: `6`. Layers: user. Applies: live.

## Commands

Prefrontal adds no `ck` commands of its own. Its program, `ck-prefrontal`, has one option meant for you: `ck-prefrontal --check-config` checks your user settings file against the schema and prints a fix for each problem, without changing the file. `ck doctor` also invokes the program's `doctor` subcommand directly; you don't need to run that subcommand yourself.

## Troubleshooting

**What `ck doctor` checks.** Agent Coordination checks whether its settings fail validation, its store has schema versions from a newer program, or its boot safety stop has tripped. A full check also runs SQLite integrity and foreign-key checks on the store and archive. These checks are read-only; a store that a running Prefrontal holds is reported as in use rather than opened.

`ck health prefrontal` shows its health and, when it isn't healthy, one of these summaries (`ck health prefrontal --verbose` adds the detail):

- "Running normally": nothing needs attention.
- "Couldn't read its own store to check its health.": the store file can't be read. Check the disk and the data folder's permissions.
- "A request is taking much longer than expected.": one request has been running far longer than it should.
- "Couldn't save a finished worker's checkout.": Prefrontal couldn't keep the work left in a finished worker's checkout before cleaning it up.
- "An automation is paused after a version conflict.": an automation flow was paused because its version conflicted; see Automations.
- "Agent wake-ups are held because a chat's status can't be read.": Prefrontal can't tell whether an agent's session is busy, so it doesn't wake it.
- "Agent wake-ups timed out because no chat host was available.": no model runner or harness was available to host the agent's session. Check Model Runner and Third-Party Harnesses.
- "Important messages to agents are queued up.": important inbox items have waited too long for delivery.
- "Its record of running work doesn't match what's saved.": Prefrontal's live view of running work and its store disagree.
- "Some recurring background work is failing.": one of Prefrontal's regular background jobs stopped with an internal error on its last run. It is tried again at its next turn; the detail names the job.
- "Finished work is waiting to be recorded.": more than five finished tasks are still being recorded.
- "Its saved health snapshot is out of date." or "Its health report has stopped updating.": the background health check has stopped refreshing.
- "Repeated failed starts tripped a safety stop, so it only reads. Run ck doctor or install a newer version; restarting alone doesn't help.": Prefrontal failed to start twice in a row with the same error and now only answers reads. Fix the cause in its log, then clear the stop with `ck doctor`. A newer version gets one normal start by itself.
- "Its store is damaged, so it only reads. Run ck doctor to see what is wrong.": the check of its store found damage while it was running. `ck doctor` names the damage and clears the stop once the store is whole again.
- "waiting for the store: another program holds it; prefrontal tries for up to 60 seconds before this start fails": another program, such as a backup or `sqlite3`, has Prefrontal's store open for writing. Close it.
- "Its data check didn't finish.": the background check of the store's internal links didn't complete.
- "Reconnecting after an update of the CortexKit service.": the service was updated and Prefrontal is reconnecting; this clears by itself.
- "Prefrontal needs a restart to recover.": an internal lock couldn't be recovered. Restart the module.
- "Can't reach the message bus, so other computers and the apps get no updates.": the CortexKit message bus is down or unreachable.
- "Shared rooms can't reach the other computers, so room posts wait until the link is back.": shared-room posts wait until the link to your other computers is back.
- "Room messages aren't being delivered right now.": the part that receives room posts from other computers isn't running.
- "Outgoing updates are queued and sending slowly.": updates for your other computers and the apps have waited more than five minutes to be sent.
- "Permission requests are being handled slowly.": permission requests are taking long to reach you; see Approvals.
- "Some coordination records are invalid and were skipped.": some records received from elsewhere were invalid and set aside.

**A launch is waiting with `queued: project cap N reached (M running)`.** The project already runs as many masons as `/workers/max_running` allows. The launch starts by itself when one finishes; raise the setting if you want more at once.

**A launch failed with `worktree_prepare_failed`.** A preparation command failed in the new worker checkout. The message names the command, its exit status and its last output lines. Fix the command in `/worktrees/prepare`, or the repository's lockfile if the command was detected; an empty list there turns the detected command off. A failing build step doesn't stop the launch; the worker starts and its brief names the failure.

**A launch ended with `launch_unbound_timeout` ("child never started").** No model runner started the worker's session within 5 minutes. No session was created, so launching again is safe. Check that a model runner or harness is running and that AI Model Routing can pick a model.

**A worker ended as "worker unresponsive after silent-stall probes".** The worker wrote nothing for a long time, didn't respond to a nudge to continue, and was stopped.

**A Fonso was told a worker is "possibly stalled".** A tool call ran past `/workers/stall/tool_call_minutes`, or the checkout saw no change for `/workers/stall/no_progress_minutes`. The notice includes evidence; Prefrontal doesn't stop the worker for it. A worker waiting on your answer to an ask is not counted as stalled, and neither is a compile waiting for a compile slot.

**A worker is waiting on a sidekick answer.** While a sidekick request the worker started is still open, Prefrontal holds that worker's stall notices. The answer arrives in the worker's inbox when the sidekick finishes, and a timed-out sidekick ends the wait with "Research exceeded its deadline.". If the sidekick's runner stops, the worker gets `Error (runner_error): the sidekick runner stopped before it produced an answer` and can ask again.

**An agent can't read an inbox item: `held_by_user_dnd`.** Your do-not-disturb or Sleep for that agent is holding the item. It stays listed and is delivered when the hold ends; end the do-not-disturb or wake the agent in Alfonso to release it.

**Setting Sleep fails with `person_route_required`.** A Sleep with no end time can only be set in Alfonso. Give it an end time, or set it there.

**Settings don't seem to apply.** A key the schema doesn't know, a wrong type or an out-of-range value refuses the whole file, and the last good settings stay in force. After a restart, a project whose file is still refused runs on your own settings. Run `ck-prefrontal --check-config` for the user file, and check a project's `.cortexkit/prefrontal.jsonc` for keys that layer may not set.
