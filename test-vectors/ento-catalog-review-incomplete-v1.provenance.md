# Entorhinal install review v2 `incomplete` member

`ento-catalog-review-incomplete-v1/` is copied byte for byte from the
pre-tag install review v2 recording at Entorhinal commit `8dea10c9`
(`crates/entorhinal-module/src/catalog_install_target/review_v2_tests.rs`).
The producer's `SHA256SUMS` has SHA-256
`e2526f16f9c6f4fa7e08f28c29967e1e7da03db5552af7615d89e25b6aaea5d6`.
This note sits outside the directory so the copied files stay identical
to Entorhinal's.

The recording adds `incomplete: [{package, version, module_id?, code}]` to
review replies whose `complete` is `false` (`incomplete.json`, and
`prepare-without-flow-consumer` in `states.json`), and the same list as
`detail.incomplete` on the `review_incomplete` apply refusal. Complete
replies have no `incomplete` member.

Prefrontal calls only `catalog.hire_prepare` and `agent.create` from this
set. `agent_hire/catalog_vectors_tests.rs` replays the incomplete reviews
as hire replies through the hire review decoder, the `review_incomplete`
refusals through the hire refusal mapping, and `hire.json`'s complete hire
reviews through the same prepare path.
