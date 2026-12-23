# Artifacts list and listed-page bundles

Tagged `artifacts-list-v1`. These samples are captured through core's management
wire handler on the paired phone's route, including route admission, dispatch and
artifact storage. Values that change from run to run are replaced by markers in
angle brackets: `<owner-agent>`, `<owner-session>`, `<ask:…>`, `<artifact:…>`,
`<bundle:…>`, `<file:…>` and `<served-at>`. `SHA256SUMS` covers every sample.

## `artifact.list_for_user`

The request and the row fields are those of `../content-list-for-user-v1/`. Each
row adds:

- `origin`: why the row's artifact exists, read from what points at it. The first
  match wins: `page_bundle` (the manifest of a page bundle), `bundle_member` (a
  file copied into a page bundle), `review_snapshot` (the copy a review round
  shows), `ask_attachment` (attached to an ask), else `published`. Treat an origin
  you do not know as listed, like `published`.
- `copies`: every copy the row stands for, newest first, as `{artifactId,
  askId}`. A copy attached to several asks appears once per ask; a copy attached
  to none has no `askId`.

By default the list leaves out `page_bundle`, `bundle_member` and
`review_snapshot` rows. Pass `include: "all"` to list every origin. `include`
takes no other value, and only the artifact list takes it.

Files with the same owner and the same bytes (`digest`) are one row: the newest
copy the request lists, with the others in `copies`. Links and unfinished
uploads have no digest and never collapse. With a project or workspace filter,
only the copies inside that filter are collapsed and named. Rows are ordered,
and `nextCursor` continues, by the newest copy's creation time and id, so no row
is skipped or repeated across pages. A cursor continues only the listing it came
from: the same filters and the same `include`.

Samples:

- `list-default.json`: one `ask_attachment` row and one `published` row. The
  first stands for two copies of one file on two asks.
- `list-include-all.json`: one row of each of the five origins.
- `list-collapsed-first-page.json` and `list-next-page.json`: the default list
  one row at a time; the second page is read with the first page's cursor.

## `page.bundle {artifact}`

Send `{"method":"page.bundle","params":{"artifact":"<artifactId>"}}` with an id
from the artifact list. Only the person's own apps may send this form: the
routes `artifact.list_for_user` admits. Any other route is refused with
`operator_required` (or the path form's `operator_carrier_required` for a route
that is not an operator app at all). The reply is the same as the other forms':
`bundle`, `reused`, `entry`, `files`, `bytes` and `omitted`, and the manifest is
read the same way. An identical file set for the same artifact reuses the earlier
bundle.

The entry is always the sealed artifact's own bytes. When the artifact records
the file it was published from (`sourcePath`) and that file still holds the same
bytes, the files next to it are collected through the owning agent's session
exactly as for the path form, with the same limits, CSS handling and omitted
reasons. Otherwise the entry is sealed alone and each relative reference it makes
is listed in `omitted` with one of these reasons:

- `source_missing`: the artifact records no source file, or that file can no
  longer be read.
- `source_changed`: the file at the source path no longer holds the artifact's
  bytes.
- `source_unavailable`: the owning agent has no live session, or no provider can
  read its files.

Refusals: `entry_not_html` (the artifact is not `text/html`), `artifact_not_found`
(no such artifact), `artifact_not_byte_backed` (a link), `entry_too_large`,
`invalid_request`, and the provider refusals the path form passes on, such as
`busy`.

Samples:

- `bundle-entry-alone.json`: an artifact with no source file; its stylesheet is
  omitted as `source_missing`.
- `bundle-siblings-collected.json`: an artifact whose source file is unchanged;
  its stylesheet and image are collected from the source folder.
- `refused-entry-not-html.json`: a stylesheet artifact.

Samples are exercised by `artifacts_list_vectors_match_real_serving_handler`.
