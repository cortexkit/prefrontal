# Ask answers in Prefrontal wake records v1

These synthetic samples are canonical JSON `{tag, write}` objects with no trailing
newline. `write` is the `display.write` arguments object; the daemon attests the
writer as `prefrontal`. The test persists the ask and its outcome, renders the
inbox member, and runs the production wake builder. `SHA256SUMS` pins the exact
bytes. The test decodes and validates each pinned write with
[`cortexkit-role-tool-display` 0.1.11](https://docs.rs/crate/cortexkit-role-tool-display/0.1.11/source/CONTRACT.md).

`single-option` is a person's selected label. `typed`, `default-on-silence`,
`form`, and `follow-up-round` carry the same `refs` as the apps' reader samples
(the occipital repository's `phone-reader-wake-ask-answer-v1` tag, file
`02-wake-records.json`), so the phone draws them unchanged:
the person typed “June highlights,” the default selected “Skip the optional
review,” and the person answered 1 of 2 form questions in the first round and
2 of 2 in round 2. The first form's other value is a recommendation, not an
answer. The builder's timestamps and excerpts come from its own inbox items.

Regenerate from the repository root with:

```sh
UPDATE_WAKE_ASK_ANSWER_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib \
  -E 'test(=inbox::wake::builder::ask_answer_tests::ask_answer_samples_pin_real_builder_bytes)'
```
