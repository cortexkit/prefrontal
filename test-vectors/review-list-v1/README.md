# Review list v1: Documents on the phone

These tagged samples are captured from the real `review.list` operator handler by `review_vectors::review_list_document_vectors_match_operator_replies`. Each JSON file contains `request`, the served `reply` or `error`, and `tags` naming the operation and case. The normal test compares complete sample bytes and `SHA256SUMS` without writing files.

- `first-page.json`: newest file review, one row and an opaque `nextCursor`.
- `second-page.json`: the same filters and returned cursor, the older file review with an agent reply, and `nextCursor: null` at the end.
- `cursor-filter-refusal.json`: reusing that cursor with a different `open` filter returns `invalid_cursor`, with `detail.reason: filter_mismatch`.
- `file-row.json`: file titles are last path components; reply count and last reply time are facts across all rounds. Core does not record which replies the phone's user has seen; the phone owns that viewing history.
- `diff-row.json`: the repository folder and the seven-character base/head commit range form the title.

The cursor is opaque to clients. Keep the effective `agent`, `open`, and `subject` filters unchanged while paging; `limit` may change. Malformed cursors return `invalid_cursor` with reason `malformed`. Pages use `(created_at_ms DESC, review_id DESC)` keyset order, not an offset, so newer inserts do not shift the next page. The default limit remains 50 and the maximum 200.

The fixture uses fixed synthetic IDs, timestamps and file paths, and a deterministic two-commit Git repository. The machine identity is normalized to `<computer>` and the temporary repository path to `<repository>/repository`; commit IDs, titles and cursor bytes are served unchanged. These samples exercise file and diff review subjects.

## Regeneration and verification

Run from the repository root (on the build server for builds/tests):

```sh
UPDATE_DOCUMENT_LIST_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/review_list_document_vectors_match_operator_replies/)'
cargo nextest run -p prefrontal-core-module --bins -E 'test(/review_list_document_vectors_match_operator_replies/)'
(cd test-vectors/review-list-v1 && sha256sum -c SHA256SUMS)
```

`reviews::list_tests::list_cursor_stays_stable_when_a_new_review_arrives_between_pages` also inserts a newer review between pages and pins equal-timestamp ordering. Store test `reviews::list_query_tests::agent_open_keyset_pages_use_indexes_without_scanning_or_sorting` prints `EXPLAIN QUERY PLAN` for the actual list SQL with agent/open filters on first and subsequent pages; it requires index searches, with no scans or temporary sort. Open-note filtering uses `review_note_open`; creation order uses the additive `338_review_list_indexes.sql` migration.

## Observed query plan

The store test's actual `EXPLAIN QUERY PLAN` output for `agent=head-a`, `open=true`, with a cursor is below. Both open-filter values and first/continuation pages are checked. Every table access is an index search; there is no full scan or temporary sort.

```text
SEARCH r USING INDEX review_list_by_agent (agent_id=? AND (created_at_ms,review_id)<(?,?))
CORRELATED SCALAR SUBQUERY 6
SEARCH n USING COVERING INDEX review_note_open (review_id=? AND state=?)
CORRELATED SCALAR SUBQUERY 1
SEARCH x USING COVERING INDEX sqlite_autoindex_review_round_1 (review_id=?)
CORRELATED SCALAR SUBQUERY 2
SEARCH n USING COVERING INDEX review_note_open (review_id=?)
CORRELATED SCALAR SUBQUERY 3
SEARCH n USING COVERING INDEX review_note_open (review_id=? AND state=?)
CORRELATED SCALAR SUBQUERY 4
SEARCH p USING COVERING INDEX review_reply_by_author (review_id=? AND author_kind=?)
CORRELATED SCALAR SUBQUERY 5
SEARCH p USING COVERING INDEX review_reply_by_author (review_id=? AND author_kind=?)
```
