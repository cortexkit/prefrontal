# Thalamus `serves` replies

These are the `serves` members of Thalamus `role.describe {"serves": true}`
replies, copied unchanged from `routing-runner-serves-v4` and
`thalamus-harness-not-installed-v1.2`. The latter recordings use fixture
programs on Linux x86-64, not a person's installation or credentials.

In the first set, OpenCode 2 is switched off, Claude Code and Antigravity
serve every model of their provider, and only Pi differs:

| File | Pi's list | `absent.pi` |
| --- | --- | --- |
| `not-installed.json` | Empty | `not_installed` |
| `broken.json` | Empty | `broken` |
| `not-allowed.json` | Empty | `not_allowed` |
| `empty-without-a-reason.json` | Empty | Not present |
| `not-known-yet.json` | Not sent | Not present |

In the second set, only Claude Code is switched on. It serves every Anthropic
model in `serves-with-program.json`, has no program in
`serves-without-program.json`, and has a program that cannot run in
`serves-with-broken-program.json`. The other harnesses have empty lists and
`switched_off` reasons.

An omitted list isn't ready yet. An explicit empty list serves nothing;
`absent` is an open set of reasons explaining why a harness can't run.
Each distinct list and set of reasons has a distinct `generation`.
