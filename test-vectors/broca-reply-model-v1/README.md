# `reply_model` in `session.read`

One made-up chat as Model Runner (Broca) answers `session.read` with
`include_display_facts: true`. `read-with-reply-model.json` names the model that wrote a
reply on four of its messages; `read-without-reply-model.json` is the same page without that
member. Broca's own test writes both files.

`a_reply_that_names_its_model_reads_like_one_that_does_not` in `prefrontal-base` reads both
with the decoders in use and expects the same messages.
