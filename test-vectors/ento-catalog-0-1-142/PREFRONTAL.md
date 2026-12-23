# Prefrontal reader notes: Agents and Projects 0.1.142 review vectors

Unmodified served vectors from Entorhinal `4ed7ab3f` (Agents and Projects
0.1.142, not live at the time of pinning), originally in that repository's
`test-vectors/catalog-review-v2/`. Every file verifies against the preserved
`SHA256SUMS` (whose own sha256 is
`372a86966c1043b7b501fb664cd2fb35e6d4130dee747f963dec9c0e7540bc2f`).
The upstream `README.md` is preserved byte for byte because it is part of
`SHA256SUMS`.

The three labelled bundles all live in this one folder at that commit:

- `catalog-review-v2`: install review v2 (`catalog.review_prepare`,
  `review_get`, `review_apply`, `review_status`, `review_compare`,
  `review_source`), including the hire half and every refusal.
- `catalog-hire-v1.5`: `catalog.hire_prepare` with `workspace_id`
  (`hire.json`: `hire-prepare-workspace`, `create-workspace-head-with-review`).
  `hire-prepare` shows the project-head form with `requested_by`.
- `catalog-installed-v1.3`: `catalog.installed` rows (`installed-on-desktop`
  in `cto-pair.json`, `phone-installed` in `phone.json`) with `here` as
  `active`/`waiting` plus `waiting_for`. No row in this set carries a package
  `title` or a `memory_profile` member; those labels describe Entorhinal-side
  handling, not vector content.

Replayed through the real prefrontal decoders by the titles/vectors test in
`crates/prefrontal-base/src/agent_hire/catalog.rs`
(`catalog_vectors_tests.rs`):

- `hire-prepare` / `hire-prepare-workspace` results do NOT decode via the v1
  hire `Review`: their sections carry `text`/`facts`, and the exact refusal is
  `missing field 'value'`. Prefrontal's prepare call never sends
  `review: "v2"`, `requested_by` or `workspace_id`, so it never receives this
  envelope today.
- Every refusal code classifies through `retryable_upstream` / `refusal`
  without panicking; only `request_key_conflict` and `consumer_unavailable`
  retry, and only `review_changed` / `review_expired` carry dedicated
  messages. The pinned table in the test records this on purpose.
- `create-with-review` / `create-workspace-head-with-review` install
  confirmations carry the shape `valid_hire_install_result` requires
  (`installed` state, package, version, journal generation).
- `catalog.installed` rows match no prefrontal struct (prefrontal never issues
  `catalog.installed`; it reads `catalog.install_generation`) and are pinned
  as data. No install-generation envelopes occur in this set; generation
  decoding stays covered by `catalog-install-target-v1`.

What adopting the new behaviour would need (not done here): send
`review: "v2"` with `requested_by` (and `workspace_id` for workspace heads)
in `catalog.hire_prepare`, decode the v2 envelope with a new review type
(subject identity plus text/facts sections, sources, packages), render v2
cards for approval (the current card reader only renders `CardRow`
label/value rows), carry `requested_by` into `agent.create`'s install, and
decide retry/dedicated handling for the new refusal codes. prefrontal's hire
path still sends the old `install.ask_id` create form. Entorhinal keeps accepting it
until both apps and prefrontal's hire card are on v2. `old-client.json`
records the `review_required` refusal that form gets after that cutover.
