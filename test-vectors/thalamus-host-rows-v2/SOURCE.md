# Host-row samples: source and use

The JSON files are unmodified recordings of the Agent Runner, made at commit
`4ca300bd5` of its repository. `synthetic_host_codes_0848_tests.rs` pins the SHA-256 digest
of each read, tag-read and display file it uses. There is one set for each code:
`continued_after_interruption`, `continued_after_output_limit` and
`continued_after_restart`.

For every read entry the test wraps the unchanged entry in a read-page envelope,
checks the runner contract's `check_host_parts` against key `0`, and checks that
core keeps one host text part with the recorded code. It also checks the actual
transcript rendering and excludes the text from canonical model parts, both worker
result builders and both quoted-assistant-reply selectors. Each exact tag-read
answer goes through `resolve_tag` and is refused as `attest_host_written`.
Each exact display row is decoded through the typed display reader, core's part
projection and the guarded host display renderer.

The notice files contain `compaction.notice` params for a compaction provider;
core has no reader for those params. Core's separately named `session.notice`
is a consent operation, not this wire format. The two `opencode2-entries*.json`
files are compaction-provider `session.entries` pages, for which no core runtime
reader exists. The tests do not read these files.
