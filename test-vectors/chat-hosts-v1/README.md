# Programs for a new chat

`chat.hosts {}` returns `hosts`, the programs that this computer's daemon
registers and that `agent.hire` or `session.open` accepts. The same read serves
the local desktop app, paired desktop apps, and paired phones. A computer
without any registered chat runner gets `{"hosts":[]}`.

Each row contains:

| Member | Meaning |
| --- | --- |
| `runner` | Runner module ID accepted by the start request. |
| `harness` | Harness ID accepted by the start request. |
| `title` | Program name to display. |
| `hire`, `quick_session` | Whether `agent.hire` or `session.open`, respectively, takes this host. These fields do not say whether it is ready today. |
| `can_leave` | Whether a chat can switch to another harness here: either within one runner or by having one runner export the chat and another registered runner import it. A missing member means a runner that would decide did not answer. This is not a promise about a particular chat or its model. |
| `state` | Whether the host is ready now or why it isn't. |

Model Runner, OpenCode 2, Claude Code, and Pi appear in that order, before any
other programs. The `state` values are:

- `ready`: the runner lists models. OpenCode 2 and Pi are also ready with an
  empty list when the runner gives no reason; they load models on demand.
- `not_installed`, `switched_off`, `broken`, `not_allowed`: the runner's reason
  for an explicitly empty list.
- `no_models`: an empty list without a reason on another program, including a
  Claude Code runner that predates reasons.
- `not_answering`: the runner didn't answer in time or didn't send the list for
  this harness. Other runners' rows are still usable.

The runner may add a new reason. A reader treats an unknown `state` as
“can't start here now, no reason known”.

`all-ready.json`, `new-computer.json`, and `runner-not-answering.json` each
contain one result body. `one-of-each-state.json` contains several result
bodies, since no single computer can show all seven states at once. The test
`chat_hosts_reply_vectors` records these bodies from the read implementation
with `CHAT_HOSTS_VECTOR_OUTPUT` set to an output directory.
