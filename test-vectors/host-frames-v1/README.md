> Host frame templates. Tests expand `{{HEAD}}` and `{{TAIL}}` with the public runner protocol constants before decoding. `{{BAD_TAIL}}` changes the final period to an exclamation mark. The checksums cover the templates. The capture process below describes the original inputs.

# Agent Runner host frame lists

These synthetic messages were recorded on Linux with the named Claude Code
versions and a loopback stand-in model. Both cases enable host frame lists in
the test build.

- `two-frames-2.1.332/`: `MID_TURN_FIRST` and `MID_TURN_SECOND` arrived while one tool call was in flight. Claude Code stored both in the user message after the tool result. The read and display facts name stored parts 1 and 2; the compaction facts name the string part IDs `"1"` and `"2"`. The first tail includes the host's inter-part newline (233 bytes); the second does not (232 bytes).
- `one-frame-2.1.331/`: `please also check the logs` arrived during one tool call. Claude Code stored the wrapped text in a standalone system message. The read and display facts name stored part 0; the compaction fact names `"0"`.

Each case contains a `session.read` entry requested with `include_display_facts: true`, a `session.history` display entry (including the row and its stable `part_keys`), and the full `session.entries` entry returned to a stand-in Magic Context provider declaring `compaction-host-frame/v2`. The JSON objects are pretty-printed with no fields removed. The messages, tools and senders are synthetic and the captures were checked for personal data before publication.

To reproduce the samples, use a scratch session and the indicated host version.
Send one or two synthetic steer messages during a tool call and record all
three read surfaces for the resulting entry.
