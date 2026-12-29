# Catalog package changelog v1 vectors

The rules are Amendment 21 of the catalog contract. In short, for what the cases
can't show by themselves:

- **Characters an entry may not hold:** U+0000 to U+001F, U+007F to U+009F, U+061C,
  U+200E, U+200F, U+2028 to U+202E and U+2066 to U+2069. The list is complete.
- **A line that starts with `## `** is a heading if the section before it has an
  entry. Any other line that isn't an entry or a single blank line between two
  sections is refused `entry`; before the first heading it is refused `preamble`.
- **`version_missing`** names the highest missing version.

`changelog.json` covers the root `CHANGELOG.md` parser, publication policy and
review selection/budgeting. Refusals give the complete wire object; `null` means
success for a check and absence for a selection. The default expected package
version is `1.0.3` unless a case supplies `version`.

- `input` is a UTF-8 string or an array of parts concatenated in order, without
  any separators. A part of the form `{"hex":"..."}` contributes the indicated
  raw bytes. `{"repeat":"...","count":n}` repeats the string `n` times.
- In expected output and input recipes, `{"repeat_items":value,"count":n}`
  represents a JSON array with `n` copies of the given value, after expansion.
  A section series (`oldest`, `newest`, `changes`) uses the same changes at each
  `1.0.<patch>` from `newest` down to and including `oldest`. An input `series`
  renders those sections with LF after every heading and bullet and no blank
  line between sections. `log` can name a prior input from `parse`.
- Budget candidates have `source: "publisher"` and default to `earlier_missing:
  false`. They use their own `entries` or the case's `default_entries`. Each
  expected map value is `[retained_prefix_length, earlier_missing]`. The byte
  count is the sum of compact JSON lengths of the retained values, not the size
  of the containing map. The UTF-8 and quoted bullets exercise encoding costs.
- `publish` cases modify the per-kind fixture body with JSON Pointer `set`
  assignments and optional top-level `body` key removal. Changelog and memory
  capability are present by default; `changelog: false` or `capability: false`
  omit them.

`SHA256SUMS` covers the original vector and README bytes. To verify from this
directory, run `sha256sum -c SHA256SUMS`.

## Example packages

`archives/` holds one pair per kind: version 1.0.0 without a changelog and 1.0.1
with one, otherwise the same package. Its `SHA256SUMS` covers the pairs. The
module that installs a kind has opened its pair with its real reader: Agent
Coordination (persona, role, skill), Automations (flow), Service Connections
(plugin), Browser and Computer Use (ability), Context and Memory Manager
(memory profile). The Catalog's side was simulated in these checks.

- The installed prompt, text, code and access are the same with and without the
  file; only the version differs.
- A memory profile with the file lists `cap/memory.changelog@1`, because its
  older readers refuse a file that they don't know.
