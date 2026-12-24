# Codemode run-scope step hooks v1

Producer: **prefrontal-core**. Consumer: the module that runs code programs, called the *executor* here.

These are successful `codemode.run_scope.open` reply bodies captured from core's
handler. They show two optional members, `step_hooks` and `omitted_tools`, for
sessions whose plan lets modules check their tool calls. The other members are
described in [`codemode-run-scope-v1`](../codemode-run-scope-v1/README.md).

An executor lists `program-step-hooks/v1` in its manifest's
`capabilities.provides` once it asks such modules for the tool calls of a
program. Core reads that at every start, together with the catalogs.

`step_hooks` is what the executor has to ask:

- `plan_id`: the identity of the plan in force when the program started, the
  lowercase hex SHA-256 of the plan as the runner received it, written as
  canonical JSON (RFC 8785).
- `items`: the plan's `step_transform_items` in their order, as they stand in
  the plan, with `preset` and `params`. Each keeps only its `pre_tool` and
  `post_tool` subscriptions, and an item without one is left out. Subscriptions in
  the phase `approve` stay, although the tools they cover aren't offered.
- `user_grants`: the plan's field, `[]` when the plan has none. An entry
  `{module, hook, tools}` lets that module replace results of those tools.

It is absent when no item is left, and when the executor doesn't list the
capability. The run's scope lets the executor open a route to the modules that
`items` names. Their own tools don't become the program's.

`omitted_tools` lists the tools that the program doesn't get because of such
hooks. It is absent when there are none. Each entry has:

- `tool`: the module's own name for the tool, and `module`, its provider.
- `code`: `step_hook_uncheckable` when a subscription with
  `on_unavailable: "refuse"` covers the tool and the executor doesn't list the
  capability. `step_hook_approval` when the executor lists it and a
  subscription in the phase `approve` covers the tool: a program can't wait for
  a person. More codes may follow.
- `message`: what a program that calls the tool should read. Its last sentence
  says whether the session can call the tool directly instead.

A subscription without `tools` covers every tool. One with
`on_unavailable: "pass"` takes no tool from a program, unless its phase is
`approve` and the executor lists the capability.

A session can require such checks while its plan can't be read. Its programs
then get no tool that runs commands or changes files; those tools stand in
`omitted_tools` as `step_hook_uncheckable`, and `step_hooks` is absent.

Both members are decided when the run is first opened and stay with it. Opening
the same run again gives the same members, also when the plan or the executor
has changed since.

The samples:

- `open-reply-fonso-checked.json`: a hook checks `bash`, `write` and `edit`
  before each call, and the executor lists the capability.
- `open-reply-fonso-unchecked.json`: the same plan, and an executor without the
  capability.
- `open-reply-result-hook-with-grant.json`: a hook reads the results of `bash`
  and may replace them, because the user granted it that.
- `open-reply-two-providers.json`: two modules in plan order. The first may
  change the input of `bash` and then checks the call. The second may replace the
  results of `bash`, because the user granted it that.
- `open-reply-approval.json`: a hook asks a person to approve `bash` and
  `nest_sweep`, a second one, which may be missing, does so for `edit`, and a
  third checks `write`. The session has `nest_sweep` only in programs, so its
  message ends differently.
- `open-reply-worker.json`: a worker's program. The hooks are those of the
  worker's own plan.
- `open-reply-no-hooks.json`: a plan without such hooks. Neither member is
  there, and the reply has the bytes it had before they existed.

Module ids and parameters are invented, and so are all tool names except
`bash`, `edit`, `read` and `write`.

Run `shasum -a 256 -c SHA256SUMS` from this directory to check the exact UTF-8
bytes, including the final newlines.

To capture the replies from the handler, run from the repository root:

```sh
CODEMODE_RUN_SCOPE_CAPTURE_DIR="$PWD/codemode-run-scope-capture" \
  cargo nextest run --locked -p prefrontal-base --lib \
  -E 'test(/codemode_scope::tests::step_hooks::/)'
(cd codemode-run-scope-capture && shasum -a 256 open-reply-*.json > SHA256SUMS)
```
