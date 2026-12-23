# thalamus-switch-calls-v1

Three switches of one synthetic chat, recorded by Thalamus from the real programs (OpenCode
2.6.7, Claude Code 2.1.357, Antigravity 1.6.1) with a stand-in model. The chat's closed messages
stay in sealed files, and only the newest ones move.

- `there-and-back/`: OpenCode to Claude Code and back.
- `without-a-marker/`: the same, but the chat's view cuts between two prompts that Claude Code
  holds as one message.
- `to-antigravity/`: OpenCode to Antigravity.

Each file is one call, numbered in its order: `{route: {harness, session}, request, answer}`.
`answer` is `{result}` or `{error: {code, message, detail}}`.

These are the calls that Prefrontal makes during a switch: `harness_move.freeze`, `.export`,
`.import`, `session.install_view` and `sealed_history.leave`. The recording has further calls for
the readers of other programs, so the numbers have gaps. The files are Thalamus's, unchanged.
