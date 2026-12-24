# Third-Party Harnesses turn events, v1

`turn-started.json` and `turn-ended.json` are byte-for-byte copies of the files
of the same names in the Thalamus repository, at commit
`07486db55fd39fc2f0111d5e5adf9c8c05623c26`, under
`crates/thalamus-harness-module/test-vectors/thalamus-turn-event-fetch-v1/`.
Each is Thalamus's own reply for one published event of a synthetic Pi session.
It holds the event's bus message id (`event_key`), its digest and its body.

On the bus the event is a notice: that id, the digest and the body's
`session_ref` as headers, and an empty payload.
`not-delivered-step2-v1/blocked--turn-ended-notice.json` is a captured notice.
Prefrontal reads the headers only, to tell which quick session is working.
