# Runner length refusal

`03-context-overflow-run-status.json` is copied byte-for-byte from Agent Runner's
`length-refusal-v1` reader samples. `SHA256SUMS` keeps the source entry for it.

The sample records a provider length refusal as `state: "error"`, with error class
`permanent` and `provider_code: "context_overflow"`. The provider's finer code is
in `provider_detail_code`, and the provider's message is preserved verbatim.
The source describes this as llm-runner 0.8.56 behavior. Its two `compaction.ride`
request samples (requests to the session's compaction provider) are not copied
because prefrontal does not consume those messages.

The reader tests use this body to check typed decoding, failed-turn accounting,
runner-head continuation/account waiting, and worker terminal failure handling.
