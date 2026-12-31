# Quick sessions, v1

These samples cover the owning computer's quick-session operations, the
session's record at the CortexKit service, which names no Fonso, and the
attribution fact the Spending Tracker reads.
The recorder uses the serving handlers with fixture providers in place of the
daemon and runners; it does not open a chat or change a live store.

A quick session's `session` is `quick-session-` and 32 lowercase hex digits, in
every version since 0.1.0. No other chat has an address of this form, so a module
that has only the address can tell what it is.

- `open-chat.json`, `open-code.json`, and `open-code-web.json` open the three
  starter catalog personas. Any installed, supported session persona may be
  opened, not just the choices returned by `session.personas`.
- `open-folder.json` opens the code persona in a project with two approved
  roots, naming the second root explicitly in `folder`.
- `open-without-project.json` opens a session in its own empty folder beneath the default worktree root.
- `open-picked-folder.json` opens a session in the existing folder supplied with `folder` and no `project_id`.
  The choice applies to that session only, and deleting the session does not remove the folder.
- `open-private.json` opens a private persona using its exact
  `local:persona-<slug>@<digest>` selector.
- `refusals.json` shows the named open refusals, including a picked folder that is missing, too broad, or unavailable.
  The two `persona_capability_unserved` refusals are for a session that a module holds up which the person allowed.
  Their `detail` names the `module` and the `reason`: `answer_unusable` for a module whose answer breaks the contract,
  and `runner_lacks_group` for one that needs capability groups the runner doesn't declare. `groups` lists those.
  `session_open_unconfirmed` isn't a refusal: the first message may have arrived and the session may be running, so
  only the same request with the same `request_key` can be repeated without starting a second session.
- `list.json` shows a snapshot of the computer's sessions, including the row
  from `open-code.json` for a catalog-persona example. The first session is
  working and the second is idle again after a run.
- `list-final-page.json` shows the final page of the same list, which carries
  no `next_cursor` key. No run event has told of its session.
- `list-private.json` shows the same private session row returned by
  `open-private.json`.
- `set-model.json` changes the model of the running session `qs_code`: `changed` is the app's request with the
  answer, `notice` what every watch gets, `same_model` the same request once more, and `refusals` shows
  `session_unknown`, `model_unavailable`, `host_unavailable` (the runner didn't take the change), `change_unconfirmed`
  (its answer got lost, so it can have taken the change) and `invalid_params`.
  After each of them but `change_unconfirmed` the session keeps its model.
- `model-moment.json` shows a costs read and a model choice for a session that can change at the next step, and for one that cannot. `change_after_this_turn` is the choice to wait.
- `folder.json` shows the Chat Views folder read for a project session, a projectless session, and an unknown session.
- `watch.json` shows a change, a reconnect, and a deletion.
- `rename.json` shows a rename, its exact replay, the list row with the person's title,
  the watch notice, a reset to the automatic title, and refusals for a too-long title and a pending deletion.
- `delete.json` shows the deletion reply.
- `attribution.json` shows the spending attribution read.
- `scope-stamp.json` shows that record as it is stamped on a call: without a Fonso.

Every watch starts with `{version, changed: []}`. Subscribe first, then list
the owning computer's sessions. If a previously known row is missing from that
successful list, it was deleted; its id cannot be used again. An unreachable
computer or a failed list says nothing about deletions. The watch takes no
cursor and does not replay deletion notifications.

A row has two optional activity members that its runner's run events set. `activity` is
`"working"` from the start of a run to its end, also while the run is paused,
and `"idle"` after it. `last_activity_at_ms` is when a run last started or
ended. Either one is absent while Prefrontal doesn't know it: `activity` after
Prefrontal restarts, until the session's next run starts or ends, and both for
a session whose runner has sent no run events. The watch names the session in
`changed` when either changes.

`list-last-turn-failed.json` shows a session with two failures in a row.
`last_turn_failed` carries the last failure's `at_ms`, `code`, and `message`,
and the streak length in `in_a_row`. It survives a restart and is absent
until a failure is known or after a turn completes. A wait, cancellation,
interruption, or a runner that cannot answer leaves it unchanged. The watch
names the session in `changed` when the recorded failure changes.

`session.list` orders by creation time, newest first. Prefrontal does not count
later sends; the apps use activity read from Chat Views to sort their display.

Open requires a host, a model and a text first message. The model is the
hire wire form `{provider, model, variant?, service_tier?}`, validated
against `route.head_choices` the way `agent.hire` checks it; a model id may
contain slashes. The first send to the chosen runner includes the message and
the session plan. The apps send later messages directly through Chat Views,
the chat carrier. The reply and list return the same
model object and both include the original `open_request_key`, requested persona
selector (`persona`), `persona_version`, and `persona_incarnation`. Each session
keeps its persona's prompt and capability chain from open even after the
package changes or is removed. If frozen material is missing when Prefrontal
serves the prompt, it refuses with `session_persona_archive_missing`.

`session.set_model {id, model}` takes the same model object as an open and checks it the same way.
By default a run in progress finishes with the old model. `session.model_change_costs {id, model}`
reads what a change would cost. Send `model_from: "next_step"` with the returned `basis` as
`model_basis` to ask for a change during the run, or `model_from: "next_run"` to wait. If the
request names a moment, the reply says which moment counts. The runner, the harness and
the persona stay. The request has no request key. After
`change_unconfirmed` nobody knows yet whether the runner took the change.
Prefrontal asks the runner until it answers: several times in the first half
minute, then with pauses that double up to ten minutes, and also before the
session's next change and after a restart. When the runner has the change, the
row changes and the watch names the session. `set_model: true` in the reply of `session.personas` says that a
computer can do it.

Once the runner confirms release, the delete reply succeeds and the row drops
from lists and is announced on watches. Saved context may still be erased in
the background, including after a restart. Prefrontal calls the provider that
was selected when the chat opened, even if its replacement is available.

`session.rename {id, title, request_key}` returns the same row shape as `session.list` under `result.session`.
It accepts a one-line title of 1–120 Unicode scalar values after trimming, or `null` to reset it.
The row's `title` is the title to show. While a person's title is set, the row includes
`title_by: "person"` and `auto_title` if there is an automatic title to return to.
Subscribe as usual: the watch names the session in `changed` when its title changes.
Repeating a successful request returns the current row without changing it or announcing
another change. If the session was deleted in the meantime, the reply is `session_unknown`.

Verify or, with the environment variable set, record the samples again:

```sh
cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(/quick_sessions/)'
UPDATE_QUICK_SESSION_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(=app_operation::quick_sessions::tests::quick_sessions_vectors_match_serving_handlers)'
```

When recording against a read-only checkout, set `QUICK_SESSION_VECTOR_OUT`
to an absolute writable output directory. The recorder writes into its
`quick-sessions-v1` subfolder.
