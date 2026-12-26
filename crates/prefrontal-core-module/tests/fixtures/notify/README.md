# Head notify samples

`head-tool.json` contains requests beside the tool-result/v1 replies captured by
`notify::tests::captured_head_tool_samples` from the production notice handler
and reply encoder, using a migrated scratch store, an attested synthetic head
scope and a frozen clock (1,000 ms). `caller: worker` uses a worker scope instead.
No push transport is called by these samples.

The samples cover send/create, keyed send/update, reopen, resolve, repeat resolve,
list, and all ten head-tool refusal codes. The app-only `notice.mute_invalid` and
`notice.cursor_invalid` codes belong to the app operation samples, not this tool.
Tool texts, refusal messages and the reply sentences are the production strings.

Regenerate from the worktree root with:

```sh
UPDATE_NOTIFY_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support --lib --bins -E 'test(=notify::tests::captured_head_tool_samples)'
```

For a remote run, name `crates/prefrontal-core-module/tests/fixtures/notify/head-tool.json`
in `return_paths`. A normal run compares the newly captured bytes with the file.
