# Ask attachments, answers and clarification photos, v1

These samples are captured by
`page_bundle_wire_tests::ask_photos::ask_attachments_vectors_real_handler_atomic_retry_and_refusals`
through the real management handler on an attested operator-device route. Uploads
use the existing `attachment.begin`, `attachment.append` and `attachment.commit`
handlers. Answers and clarifications adopt sealed artifacts owned by the asking
agent. Before adoption removes the staging files, delivery code uses the upload
ids to pin the bytes.

## Wire and reads

`ask.persist_answer` (single-question, form, or a review verdict with
`reviewRound`) and `ask.request_clarification`
accept optional `attachments: [{attachment_id, filename}]`, up to four distinct
committed uploads of `image/png`, `image/jpeg`, `image/webp` or `image/gif` per call.
There are no inline bytes or file paths in these operations. Form answers still require
`answers` and `expectedRevision` rather than `answer`. Photos are accepted only
on the operator route. Parked-policy (permission) answers refuse photos
with `attachments_not_supported_for_ask`; their clarification channel is unchanged.

Every ask row the apps read carries `answerPhotos`, always present. It is `true` when an answer to that ask may carry photos, review asks included, and `false` for parked permission asks, which refuse answer photos. Show the photo button only when it is `true`. The read and the refusal use the same rule, so they never disagree.

Reads retain the answer's existing text shape and add `answerArtifactIds` and
`answerAttachments`. Thread entries retain `artifactIds` and add `attachments`.
Each response attachment pointer includes `{artifactId, title, mime, byteCount}`
using the existing artifact pointer shape (including its kind and sealed status).
If the stored image header gives a usable display size, the pointer also carries
both `width` and `height` in pixels. The existing top-level attachment list also
includes associated artifacts, as it does for earlier thread attachments.

File artifacts captured from disk also carry optional `sourcePath`: the absolute
path on this machine that core read when the file was attached, after resolving
`~/` and project-relative inputs. The file may have changed or been deleted
since; a worker's path disappears when its checkout is reclaimed. The ask always
shows the stored copy of the bytes, never re-reads that path. Bytes-only artifacts,
URL/link artifacts and older rows omit `sourcePath`, never return null or empty.
The same optional camelCase field is served by `artifact.get`.

The answer or clarification, ordered artifact links, inbox notice and immutable
retry reply commit together. A review verdict's round of notes commits in the
same transaction: the round, the answer and the photos are all stored or none
is. A round field over its cap is refused before any upload is adopted.
Retrying the same request id, text/answers, review round and ordered
upload ids returns the first reply even after adoption has removed the uploads.
No adoption or lifecycle mutation survives a refused call. The test also injects
an inbox insertion failure and checks rollback before retrying the answer.

## Samples

- `answer-two-photos.json`: one answer with ordered PNG and rotated JPEG uploads.
- `clarification-one-photo.json`: one clarification with a PNG upload.
- `ask-read-both.json`: the resulting ask, with both sets of attachment pointers.
- `ask-read-pictures.json`: the complete picture has both dimensions; the
  truncated and oversized headers have neither.
- `clarification-after-agent-file.json`: a text-only clarification whose reply
  keeps the file pointer from an earlier agent entry, as `ask.get` does.
- `ask-read-source-file.json`: an ask with a file core read from disk, including
  `sourcePath` on its artifact pointer.
- `ask-read-bytes-and-link.json`: the same file bytes attached without a path,
  and a URL attachment; both omit `sourcePath`.
- `read-review-ask.json`: an `ask.get` read of a review ask, `answerPhotos: true`.
- `read-parked-policy-ask.json`: an `ask.get` read of a parked permission ask,
  `answerPhotos: false`, so an app hides the photo button for it.
- `review-verdict-photo.json`: a review verdict with one note and one PNG upload.
  The reply carries the review fields a verdict without photos returns
  (`review`, `reviewRound`, `clientNoteIds`) and the answer's photo pointer. The
  reviewing agent's answer notice carries the photo as a file part.
- `refused-unknown.json`, `refused-incomplete.json`, `refused-expired.json`,
  `refused-too-many.json`: the existing enqueue-gate refusal codes.
- `refused-pdf.json`, `refused-other-mime.json`: `attachment_not_image`.
- `refused-policy.json`: the permission answer channel rejects photos before
  upload adoption or any other write.
- `runner-notice-text.json`: the actual inbox renderer's answer notice, including
  the exact photo annotations after the existing template text.
- `runner-send-content.json`: the actual runner-head adapter's outgoing
  `session.send`, after typed chunked upload calls have committed the two photos.

Core checks the committed upload's MIME against the allowed photo types. The
request does not supply a MIME type.

The image bytes and runner are synthetic; these samples prove core's handler,
storage, rendering and adapter requests, not a model's image interpretation.
Generated request, agent, session, artifact, upload and send ids are replaced by
angle-bracketed markers; the ask and response times are fixed. The disk fixture's
absolute path is normalized to `/fixture/attached/source.txt`. Other fields are
compared byte for byte. `SHA256SUMS` covers every generated JSON file.

## Reproduce

Regenerate locally from the repository root:

```sh
UPDATE_ASK_ATTACHMENT_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/ask_attachments_vectors_real_handler_atomic_retry_and_refusals/)'
```

On a build server with a read-only checkout, set `ASK_ATTACHMENT_VECTOR_OUTPUT`
to the absolute path of a writable output directory. Copy the generated JSON
files and `SHA256SUMS` from that directory back into this sample set.

Normal verification regenerates in memory without writing files; run it on the
build server, with the other ask/inbox/attachment/runner-head tests:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/ask_attachments_vectors_real_handler_atomic_retry_and_refusals/)'
```

The ordinary verification compares every sample and the checksum manifest. It
must run without `UPDATE_ASK_ATTACHMENT_VECTORS`.
