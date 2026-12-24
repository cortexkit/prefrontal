# Ask append samples, v1

Real-handler samples of one `ask` append for the desktop app, which draws an
agent's append as a card that opens the ask at that entry. Every file is
captured from the real runner-head tool path, never written by hand: the
`ask` handler in
`crates/prefrontal-core-module/src/runner_head_tool_runtime.rs` (the
`append` arm) and its renderer `render_append` in
`crates/prefrontal-ground/src/render/ask/mod.rs`. The pinning test is
`ask_append_vectors_match_real_runner_head_handler` in
`crates/prefrontal-core-module/src/ask_append_vectors_tests.rs` (wired into
`runner_head_tool_runtime_tests.rs`, beside the other runner-head tool
tests). It files a fixture ask, seeds one earlier thread entry through the
same tool call, then pins the second append. All identities and content are
synthetic.

## Files

- `input.json`: the tool input exactly as a model sends it (the call's
  arguments object): `{"action":"append","id":"ask_…","text":"…"}`.
- `reply.json`: the tool reply exactly as prefrontal returns it to the
  runner: the `tool-result/v1` envelope (`content` text plus `isError`,
  see `tool_result_pages::result`). It carries **no `structuredContent`**:
  the append render returns prose only, and `ProgramReply::rendered` keeps
  structured data only when it is an object, so prose-only replies stay
  prose-only. The `requestID` and the `threadLength` travel in the text,
  not in a structured field.
- `ask-get.json`: the `ask.get` reply the apps read afterwards (the
  management wire envelope around the `ask.get` result), showing the new
  thread entry.

## Facts checked in code

- The handler accepts **no name other than `id`** for the ask. The head
  contract (`generated/head-tool-contracts.json`, served through
  `runner_head_tools::input_schema`) declares only `id` with
  `additionalProperties: false`, so `request_id` and `requestID` are
  refused at schema validation (`invalid_request: Additional properties
  are not allowed …`), and the handler itself reads only `args["id"]`
  (`validate_ask_arguments`, and `let id = trimmed(&args["id"])` in the
  `append` arm). A call without `id` reaches the handler and is refused
  with `invalid_argument: id is required to append clarification
  context.` All three refusals are asserted by the pinning test.
  (Programs can only list, read and dismiss asks; append is a direct
  tool call, so there is no second spelling on another path.)
- **`threadLength` in the reply is computed in the same write as the new
  entry.** `dispatch` handles `ask.append_context` in one store
  transaction: it pushes the agent entry onto the thread and returns
  that same post-push thread vector; the tool layer takes
  `appended["thread"].len()` from the returned value, with no second
  read. So the count always equals the new entry's 1-based position at
  commit. A person's clarification landing at the same moment cannot
  break this: both writes serialize in the store transaction and entries
  are append-only, so a clarification that commits first is counted and
  stays below the new entry, while one that commits later does not move
  it. The pinning test asserts the invariant end to end: the reply text
  says 2 entries, and `ask.get` shows exactly those 2 entries in order
  with the sampled text last.
- **A `ThreadEntry` carries `who`, `text` and `atMs`**, plus optional
  `deliver`, `attachmentIndexes` and `artifactIds` (`AskThreadEntry` in
  `crates/prefrontal-core-store/src/ask.rs`; the served projection adds
  resolved `attachments` pointers when an entry references artifacts).
  The samples carry `who`/`text`/`atMs`/`deliver`: the fixture attaches
  no files, and each entry's `deliver` is the push-routing decision the
  ask's push task records asynchronously after the append. The fixture
  has no presence data, and unknown presence routes an ask to the phone,
  so both entries (and the ask's top-level `deliver`) read `"phone"`;
  the test waits for both decisions before capturing, so the pin is not
  a scheduling race.

## Normalization

`askerSessionID` and `askerAgentID` are replaced with `<asking-session>`
and `<asking-agent>` (as in `test-vectors/ask-closed-v1`), and every
thread `atMs` is replaced with a fixed `2000 + 1000 * index`: the store
stamps entries with the wall clock, and the samples pin order and
content, not capture time. Nothing else is rewritten.

## Reproduce

Canonical form: `serde_json` pretty output with sorted keys, UTF-8, one
trailing newline. `SHA256SUMS` covers the three JSON files; check with:

```sh
cd test-vectors/ask-append-v1 && shasum -a 256 -c SHA256SUMS
```

From the repository root, verify without any update flags:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(ask_append_vectors_match_real_runner_head_handler)'
```

To regenerate the writable files, run the same test locally with
`UPDATE_ASK_APPEND_VECTORS=1` (a remote build server cannot rewrite
tracked samples). With `PRINT_ASK_APPEND_VECTORS=1` the test instead
prints each `ASK_APPEND_VECTOR <filename> <json>` line with the real
capture; pretty-print that JSON with a final newline, then recompute the
sorted checksum manifest and verify again without either flag.
