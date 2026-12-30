# Core wake records v1

Tagged samples for Occipital, the phone app and the desktop app, using
`cortexkit-role-tool-display =0.1.4`, sections 2 and 8 of its
[CONTRACT.md](https://docs.rs/crate/cortexkit-role-tool-display/0.1.4/source/CONTRACT.md).

Each JSON file is a canonical `{tag, write}` object encoded with the JSON
Canonicalization Scheme (JCS, RFC 8785). `write` is the
`display.write` arguments object, with no claimed sender. The daemon attests
core's sender identity. `write.body` is the immutable wake record; consumers
join it to a runner chat-message row using the session id as named by that
runner, the daemon-attested core sender, and core's send id. The runner is
provenance, not part of the record's immutable key.

These files were recorded by core's production
item builder and limit cutter, using synthetic inbox fixtures and the real
peer/room renderers. They are not captured production messages. The generator
is `inbox::wake::builder::tests::record_local_samples`; it validates every
sample with the contract's writer checks before writing. `SHA256SUMS` covers
the exact canonical bytes, without a trailing newline. A normal unit test
compares the builder output against these checked-in bytes.

The family-named tags show the full inbox mapping. Task-backed ask wakes use
`worker_question`; taskless questions use `notice`, and `acc_`/`el_` questions
and answers use `approval_card` (`approval_acc` and `approval_el`). Legacy
multi-message peer members expand to one item per `pm_` id. Room folds use one
item for their sequence range, not one per post. `count_cut` and `size_cut`
show prefix retention and the `omittedItems` marker, included in the byte
budget. Excerpts use event text (for example a room post with its author's
name, a worker's question or notice title, or a peer's message body), not the
framing added to the model's prompt. The writer strips formatting, collapses
whitespace, and clips the preview to 200 characters including the ellipsis.
Counted-only members preview the delivered count, except a room fold with
previewable post text uses the selected post even when the agent only gets a count.
Names are synthetic registry names; they are optional when core has no name.
A `notice` item's `refs.title` is a short label written for the person reading
the app ("Your answer", "Stuck work", "Plan update"). Every family core
delivers today has its own label; a family added later shows the shared system
label for its key prefix, or "Notice". Draw the title as given; it is not a key
to match on, so use `refs.family` for logic.

`mail_notice` includes the assignment, count and opaque Mail reference under
`refs.about`. Build the row that a person sees from its `count` and `address`:
the excerpt goes on with a line for the Fonso. The reference is local to the source and grants no access itself.

To regenerate from the repository root:

```sh
cargo nextest run --locked -p prefrontal-runners --lib --run-ignored only \
  -E 'test(=inbox::wake::builder::tests::record_local_samples)'
(cd test-vectors/wake-records-v1 && shasum -a 256 -c SHA256SUMS)
```

The media-error text fallback, whose send id is `<send_id>-text`, deliberately
has no second record yet and draws a plain card. Its initial media send still
uses the stored original record.
