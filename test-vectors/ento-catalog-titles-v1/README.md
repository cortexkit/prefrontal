# Catalog package titles reader vectors

Samples built by Entorhinal showing how catalog replies carry package `title` fields:
every `title` is optional, and untitled packages omit it.

Upstream: `shared-ento-samples/catalog-titles-v1/` (its SHA256SUMS file's own
sha256 is `a0416aed012f9fda834f5ef620a1d7259b0afd6c0401245321056435b4bddbae`;
all three files verified against it before pinning here).

- `catalog-install-review-v1--subject-titles.json`: `catalog.install_target_set`
  review replies. The install review's `subject` gains optional `title`
  (titled `@cortexkit` skill, untitled skill, titled third-party persona).
  Nested persona and flow package entries are unchanged.
- `catalog-review-v2--subject-titles.json`: `catalog.review_prepare` review
  replies with the same three subject cases. Sections keep their v2 shape
  (`text`/`facts` with `module_id`); only the subject carries `title`.
- `catalog-installed-v1--titles.json`: `catalog.installed` rows for the app
  and phone audiences. Rows gain optional `title` (titled, untitled, absent).

Replayed through the real prefrontal decoders by the vectors test in
`crates/prefrontal-base/src/agent_hire/catalog.rs`
(`catalog_vectors_tests.rs`): review subjects decode via `Subject`, v1
sections via `CardRow`, and the whole set is pinned by `SHA256SUMS`.
Prefrontal never issues `catalog.installed`, `catalog.install_target_set` or
`catalog.review_prepare`, so those envelopes have no full-envelope decoder
here; the `catalog.installed` rows match no prefrontal struct and are pinned
as data. No install-generation envelopes occur in this set; generation
decoding stays covered by `catalog-install-target-v1`.

To re-pin after an upstream refresh:

```sh
(cd test-vectors/ento-catalog-titles-v1 && shasum -a 256 *.json > SHA256SUMS)
```

## Display note (no display changes made)

No prefrontal title-showing path can prefer `title` yet, and none was
changed. The hire card renders Entorhinal-composed `CardRow` label/value text, so
a title would have to arrive inside that text from Entorhinal. The app/phone rows
prefrontal serves are built from in-memory `CatalogPin`s, which carry no
title; surfacing one would need the title plumbed through the install target
and generation closure first. `FlowPersona.title` is a separate Basal
registration display name, not the catalog package title.
