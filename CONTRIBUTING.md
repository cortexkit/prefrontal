# Contributing to prefrontal

## Issues are welcome, pull requests aren't accepted for now

The best way to help is an [issue](https://github.com/cortexkit/prefrontal/issues). For a bug, give the steps that reproduce it, what you expected, and the version or commit. For an idea, describe the problem it solves; the solution is worked out in the issue.

We don't accept pull requests for now and make all changes ourselves. Please don't spend time on one, even when we've agreed on an issue. The [MIT license](LICENSE) lets you change your own copy as you like.

Report security problems as [SECURITY.md](SECURITY.md) describes, not in an issue.

## Build and test

[README.md](README.md#build-and-test-from-a-fresh-clone) lists the tools and the full set of commands. While you work, run only the tests for what you changed, for example:

```sh
cargo nextest run --locked -p prefrontal-base --lib -E 'test(/inbox::/)'
```

CI runs the complete public test selection and the repository checks on every change.

## What a change needs

We hold our own changes to these rules:

- **A regression test for a bug fix**, one that fails without the fix.
- **No weakened checks.** Don't silence a type error or a lint, delete a test, or loosen a repository check to get a green run.
- **A refusal that names its subject.** An error message says what was refused and why, not only what to do about it.
- **Comments that explain the reason** to a reader who has none of your context. No task numbers, chats or review rounds.
- **All three systems.** Prefrontal runs on macOS, Linux and Windows, so code that relies on one of them needs a working path for the others.
- **No private data.** Test data uses invented names, ids, times and paths. `python3 scripts/check-public-tree.py` catches many mistakes, but not all; it reads committed files, so run it after you commit.
- **A new migration** for every change to the stored data, never an edit of one that has shipped.

## Where things are

- [ARCHITECTURE.md](ARCHITECTURE.md): how prefrontal is built and where authority lives.
- [STRUCTURE.md](STRUCTURE.md): which crate holds what, and where new code goes.
- [docs/README.md](docs/README.md): specifications and the settings reference.
- [`.cortexkit/WORKER.md`](.cortexkit/WORKER.md): instructions for the coding agents that work on this repository. Some of its commands need the maintainers' build servers.
