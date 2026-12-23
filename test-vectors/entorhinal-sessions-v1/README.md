# Session reference vector

`session-ref-v1.json` is a synthetic `llm-runner-v1` session reference vector.
The reader test checks the first 16 bytes of SHA-256 over the RFC 8785 encoding
of the harness, project root, and session ID, including the project root’s
trailing slash when present.

The served Entorhinal wire samples are pinned separately in
[`agent-sessions-v1`](../agent-sessions-v1/). They use fixed references and
do not test how Prefrontal computes them.
