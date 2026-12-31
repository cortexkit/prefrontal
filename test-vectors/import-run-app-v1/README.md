# Desktop chat import samples

Each JSON sample shows a management method, its params, and its reply bodies in
order. A watch ends after the final `import` frame; the transport stream-end is
not a JSON body. Only unscoped routes the daemon identifies as belonging to the
local `alfonso-desktop` operator app can call these methods.

The Rust `import_run_app::tests::real_handler_samples` test drives the app
handlers against a scratch store with a fixed clock, ID source, and fake owners.
`/import-sample` stands in for the test's real scratch folder. The test compares
the files and `SHA256SUMS` byte for byte.

A project can be imported without a chat, for its memories and notes only. Such
a project has one row, `kind: "project"`. Send it only to a version that
declares `import-knowledge-only/v1`.

`oldProjects` on a project names old Magic Context projects whose folder is
gone, by the ids from Magic Context's own list. Their memories and notes come
into this project. A project takes at most 200, and each id may stand in one
project only; anything else is refused with `field: "oldProjects"`. Send the
member only to a version that declares `import-old-projects/v1`.

A chat's `model` takes `provider`, `model` and `variant`, and its `service_tier`
from a version on that declares `import-model-service-tier/v1`. An older one
refuses the whole import when that member is there.

The finished row of every project, with chats or without, has `brought`: how many
memories and notes of the project are here now. A second import counts those that
were here already, too. The member is missing while the row runs, after a stop,
and for an import by an older version.

Every imported chat becomes a Fonso, an agent with a persona, and needs that
persona's package on the computer. Creating the first Fonso installs it, which
can take a minute, and the other chats wait for that. Such a row has
`installing: {"package": …}` until its Fonso exists; otherwise the member
is missing. When the install fails, the row stops with `persona_install_failed`,
nothing was created for that chat, and Try again repeats the install. Its
`stopped.detail` has the `package` and the `reason`, the refusal's own code.
`publisher_trust_required`, `publisher_not_trusted`, `hire_catalog_pick_required`,
`pick_invalid` and `review_too_large` need the person: the package's review in the
Catalog asks what an import can't, and then Try again goes on. An older version
sends the `reason` without the `package`.

A chat from OpenCode 1 is converted during `prepare`, which can take minutes. Its
row then has `converting`: `{"done_messages": …, "all_messages": …}` once the
counts are known, `{}` before. They change at most every five seconds. The member
is missing outside that, also after a refusal and after Try again.

- `status-installing-persona.json`: a chat whose persona is being installed.
- `status-persona-needs-the-person.json`: a persona that brings something from a
  publisher the person hasn't confirmed.
- `status-converting.json`: a chat at `prepare` whose conversion reports counts.
- `status-converting-waits.json`: the same without counts, such as while the chat
  waits for another chat's conversion to end.
- `start-knowledge-only.json`: one project with only its `projectId`; `hires`
  may be left out, too.
- `status-knowledge-only-{running,done,stopped}.json`: that run under way,
  finished, and stopped for good.
- `start-knowledge-and-chat.json` and `status-knowledge-and-chat-{running,done}.json`:
  one run with a project that has a head and one that hasn't.
- `start-chat-after-knowledge.json` and `status-chat-after-knowledge-done.json`:
  the same project a second time, now with its chat.
- `start-hires-without-head.json`: hires without a head are refused.

The full sample list is in `SHA256SUMS`. The create-stop and retry examples
include:

- `status-invalid-name.json`: the head Alfonso's name was not accepted.
- `status-invalid-tag.json`: the head Alfonso's tag was not accepted.
- `retry-name-and-tag-accepted.json`: a retry after a name conflict supplies a
  new name and matching tag, and returns the head row to pending.
- `{list,status}-code-history-stopped.json`: a previously final `code_history`
  refusal now appears retryable. The old row has no owner detail recorded.
- `{list,status}-code-history-pending.json`: after retry is accepted, the same
  run is running and its head row is pending at `code_history`.
- `{list,status}-history-stopped.json`: a previously final `history`
  `invalid_params` refusal is now retryable.
- `retry-history-accepted.json`: Try again resumes the same row at `history`
  without creating another agent or repeating earlier steps.
- `status-model-not-usable.json`: the program couldn't start with the chat's model;
  `stopped.retryWith` offers `model` and `stopped.detail.model` names the old choice.
- `retry-model-accepted.json`: another model is chosen for the same unadopted chat.
- `retry-model-not-allowed.json`: a model is sent for a row that stopped before start.

To regenerate, run that filtered test with `RECORD_IMPORT_RUN_APP_SAMPLES=1`.
