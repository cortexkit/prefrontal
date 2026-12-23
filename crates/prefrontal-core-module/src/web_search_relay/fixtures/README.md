# Plexus code search relay fixtures

The descriptor was captured from Plexus commit `31154925` (in the
Plexus repository, not this repository).

- `code_search.descriptor.json` is the verbatim `code_search` entry from
  Plexus's `tool.catalog` reply. Plexus's preflight-reader-search fixture test
  pins that catalog reply to its real handler output.
- `code_search.reply.json` has the shape of a reply from Plexus's tool handler
  for a `code_search` call: the search results and the
  `content`/`isError`/`structuredContent` envelope around them. The
  repositories, paths and code lines in it are invented.

SHA-256:

| File | SHA-256 |
| --- | --- |
| `code_search.descriptor.json` | `f9c1faa3d50e9dfa6ca8ea333c5e2d038612918927a235108971ef4e1602b86c` |
| `code_search.reply.json` | `aef4b5be9a19de11ec528a4c31b22a59b3fa88390571e35f7914af010278e301` |
