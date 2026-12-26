# Ask attachment page bundles

Tagged `page-bundle-vectors-v1.1`. These samples are captured through core's
management wire handler, including route admission, `ask.get` read authorization,
manager dispatch and artifact storage. The path-form samples remain in
`../page-bundle-v1/`.

## Request and reply

Send `{"method":"page.bundle","params":{"ask":"<requestID>","artifact":"0"}}`.
`ask` is `ask.get`'s `requestID`. `artifact` is a string: an inline attachment's
zero-based `attachments[].index` converted to decimal text, or the exact
`attachments[].artifactId` for an artifact-backed attachment. These are the existing
ask identities, not new ids. An index out of range and an artifact not associated
with that ask both refuse as `artifact_not_on_ask`. No caller identity, harness,
session, path, network policy or publisher can be supplied in this form.

Success is the usual `result` envelope with `bundle`, `reused`, `entry`, `files`
(a count including the entry), `bytes` (the sum of file sizes), and `omitted`
(an array of `{path, reason}`). `bundle` is the sealed manifest artifact id. Read
it using `artifact.stat` and `artifact.read_range`, exactly as for a path bundle.
The manifest fields are unchanged: `version`, `entry`, `files`, `omitted`,
`network`, `agent`, `session` (`harness`, `session`), and `created_at_ms`.
Each `files` key is a relative path; its value has `artifact`, `sha256`, `size`,
and `mime`. The entry bytes are copied unchanged, so their SHA-256 is unchanged.
`ask.get` currently exposes inline attachment metadata without a `sha256` field;
the manifest supplies the digest of the stored bytes, as artifact byte reads do.

Refusal envelopes use `code` and `message`, with `detail` where applicable.
`ask_not_found` and `artifact_not_on_ask` add `detail.ask`. Other applicable codes
are unchanged: `invalid_request`, `session_unknown`, `entry_not_html`,
`entry_too_large`, `artifact_not_byte_backed` (a link has no HTML bytes), and the
serving route's `operator_carrier_required`. Provider
refusals do not apply to ask bundles: no provider is contacted.

## Resolution and authority

Only the routes admitted for the path form are admitted here: the paired phone's
Callosum-attested operator route and the local development operator admission.
Core also runs the caller through `ask.get`'s admission and read filter before
bundling. The asking session is attribution, never the caller's read authority.
Answered, dismissed and expired asks remain readable and bundleable.

The publisher and network come from the asking session's records, using the
same plan/network classification and sealed artifact storage as the path form.
After a head's chat moves to another session, its own questions use the head's
current session instead of the one that filed them.
The phone can present Page first and Source second without treating the original
attachment as a directory or granting it any new file or network authority.

Relative HTML and CSS URLs resolve only to byte-backed attachments of the same
ask. Matching prefers an exact title, then an unambiguous file name. URLs retain
case. Query strings and fragments are removed, percent escapes decoded and dot
segments normalized; no path may ascend above the bundle root. The manifest
uses the resolved reference's path, including subdirectories, so the browser can
request that path without rewriting the source bytes. Base tags do not change
the sealed root. Scripts, images, stylesheets and linked HTML may be included;
CSS resources and imports remain ask-local and subject to the file/count/total
limits. A relative reference with no unique byte-backed attachment is omitted
with `not_in_attachment`. Remote references are not fetched (`remote`); other
non-relative URLs are `not_relative`, as in the path-form safety vocabulary.

## Samples and markers

- `entry-only.json`: inline HTML, selected with `artifact: "0"`.
- `artifact-entry.json`: the same HTML stored as an associated artifact, selected
  with `attachments[].artifactId`.
- `sibling-attachments.json`: case-preserved stylesheet, percent-escaped image
  and linked HTML; all are attachments of the same ask.
- `omitted-reference.json`: missing local script and an unfetched remote image.
- `omitted-link-attachment.json`: an associated link is not fetched or treated
  as a file attachment.
- `refused-*.json`: each applicable request/entry/session/admission refusal,
  including separate out-of-range inline index and foreign artifact samples.

Generated ids are replaced with `<asking-agent>`, `<asking-session>`,
`<ask:NAME>`, `<attachment-artifact>`, `<link-artifact>`, `<bundle:NAME>` and `<file:NAME:PATH>`.
`created_at_ms` is `<served-at>`. All other fields, including digests, are compared
byte for byte, and `SHA256SUMS` pins the sample bytes.

## Reproduce

From the repository root:

```sh
UPDATE_ASK_PAGE_BUNDLE_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/ask_page_bundle_vectors_match_real_serving_handler/)'
cargo nextest run -p prefrontal-core-module --bins -E 'test(/ask_page_bundle_vectors_match_real_serving_handler/)'
```

`PRINT_ASK_PAGE_BUNDLE_VECTORS=1` prints the generated files as one base64-encoded
JSON map, for retrieving captures from a remote runner. Without either variable,
the test regenerates the samples in memory and compares every file byte for byte.
