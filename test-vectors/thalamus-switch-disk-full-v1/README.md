# A switch refused because the disk is too full (Third-Party Harnesses 0.1.5)

`session.freeze.refusal.json` is the error body that the handler gives a freeze of a chat which is about to
change its program, with 511 MiB free. It isn't a capture from the wire: it's the value that the test
`sealed_freeze_refuses_low_archive_space_before_holding_the_chat` compares the handler's real refusal with
(`crates/thalamus-harness-module/src/runner/harness_move/tests/sealed_calls.rs`, commit 1b314185eb).

Both numbers are whole bytes. The chat isn't held after this refusal, and the same request may be sent again.
`needed_bytes` is a fixed reserve, not the size of the chat. The background work that keeps older messages
ready stops earlier, below 5 GiB; a switch then prepares them itself.
