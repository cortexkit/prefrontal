# Broca restart and resume replies

Broca recorded these bodies at its serve boundary on 1 December 2026 using a scripted provider and an on-disk store. They describe the synthetic run `r1`: parked after a restart, acknowledged when the caller repeats its `send_id`, completed after resumption, or explicitly cancelled. The crash orphan reads open the session and report the recovered restart pause; the stored-read refusal describes the same orphan before open, not a captured RPC error envelope. The restart-loop cases record a terminal interruption after repeated cuts.

The subscribe captures contain control and display frames from either side of the restart. Preserve the source bytes and verify them with `sha256sum -c SHA256SUMS` from this directory.
