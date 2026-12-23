# text-references-v2

Test vectors for `cortexkit-occipital-refs` rules version 2. Each expected span
uses UTF-8 byte offsets into the example text.
`SHA256SUMS` lists the SHA-256 of every other file here
(`sha256sum -c SHA256SUMS`). Run the crate's tests with
`OCCIPITAL_BLESS_VECTORS=1` to regenerate them; without it a test fails if
regenerating would change any byte.

`cases.json` is a list of cases:

    {"name", "project", "text", "references": [{"start", "end", "kind", "target"}]}

- `project` is the project record as core serves it beside an agent, or
  `null` for text with no project (a room post by the person). Only its
  `repository` member matters to the rules.
- `start` and `end` are UTF-8 byte offsets into `text`; the mention is
  `text[start..end]`.
- Replaying a case means calling the rules with `text` and `project` and
  getting exactly `references`, in order.

The rules are in `crates/occipital-refs/README.md`.
