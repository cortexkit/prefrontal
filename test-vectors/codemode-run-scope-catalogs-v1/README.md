# Codemode run-scope catalogs v1

Producer: **prefrontal-core**. Consumer: **Basal**, the codemode run executor.

These are successful `codemode.run_scope.open` reply bodies captured from core's
handler. They show the optional member `tool_catalogs`: the `tool.catalog`
answers core read a moment ago to choose the program's tools, so Basal doesn't
ask the same modules again. The other members are described in
[`codemode-run-scope-v1`](../codemode-run-scope-v1/README.md).

`tool_catalogs` maps a module id to an object:

- `answer`: the module's `tool.catalog` answer, unchanged and complete.
- `preset`: the preset core's request named, and which the module served.
  Absent when the request named none; `answer.presets` then lists what the
  module serves.

The entry for `prefrontal` is what core's own `tool.catalog` answers on the
program's scope, not on the scope of the agent that started it: core's program
tools have other `modes` there.

Only modules that stand in the reply's `catalog` have an entry, and any of them
may be missing. Basal then reads that module itself. A module is missing when:

- it offers `tool-catalog-removed/v1` and core's request named a preset or
  single tools. An answer to such a request never says why other tools are gone,
  so a program would read "no such tool" instead of who switched a tool off;
- core doesn't know yet whether it offers `tool-catalog-removed/v1`;
- its answer would make the reply larger than the daemon delivers.

The samples:

- `open-reply-head.json`: a head's program with four modules. `aft` was asked
  with a preset, `entorhinal` without one, and its answer carries `removed`.
  `prefrontal` is core itself. `plexus` stands in `catalog` but not in
  `tool_catalogs`, because core asked it for single tools.
- `open-reply-repeated.json`: the same run opened again. Core stores only the
  short list with a run, so the reply has no `tool_catalogs`. Its bytes are
  those of a reply from before the member existed.
- `open-reply-worker.json`: a worker's program, with the worker preset.
- `open-reply-sidekick.json`: a sidekick's program. Its tools were frozen when
  its session began, so the reply never has the member.

Module ids are real. Tool names, texts and notices are invented, except in the
`prefrontal` entry, which holds core's own tools at the time of the recording.
Their texts change often, so core's test compares everything but that answer.

Run `shasum -a 256 -c SHA256SUMS` from this directory to check the exact UTF-8
bytes, including the final newlines.

To capture the replies from the handler, run from the repository root:

```sh
CODEMODE_RUN_SCOPE_CAPTURE_DIR="$PWD/codemode-run-scope-capture" \
  cargo nextest run --locked -p prefrontal-base --lib \
  -E 'test(/codemode_scope::tests::tool_catalogs::/)'
(cd codemode-run-scope-capture && shasum -a 256 open-reply-*.json > SHA256SUMS)
```
