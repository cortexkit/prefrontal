# Open a session and upload seat pictures before the first send

`exchanges.jsonl` captures request and reply bodies from Broca's real serve
handler. It includes discovery and lost-reply cases. Channel 7 is bound to the
session with its owner's attested plain scope. Channel 23 is bound to a
different, unopened session. The test stops and seals the first runner, then
rebinds against the same state root. The separate panel fixture has an unscoped
bind on channel 9 and a plain owner scope on channel 10, both for the same
initially unknown session. The model and the panel fixture's provider catalog
are stand-ins; serve, upload staging, plan admission, and the session store are
real. No live provider calls are made. The discovery reply reports the
checkout's actual package version, not the intended release number
(`crates/broca-module-serve/src/serves.rs:19–24`, `Cargo.toml:51`).

## 1. Discovery and limits

The writer declares the top-level `capabilities` entries `adopt`, `adopt_open`,
and `attachments`. `majors[].ops` for `version: "llm-runner/v1"` lists
`session.adopt`, `session.upload_begin`, `session.upload_append`,
`session.upload_status`, `session.upload_commit`, and `session.media_read`
(`crates/broca-wire/src/role.rs:578–583,688–711`). There are **no discovery
members for upload size, count, or allowed MIME types** by contract
(`CONTRACT.md` of `cortexkit-role-llm-runner` 0.10.40).
The `max_bytes` reply member limits transcript-read pages, not uploads
(`crates/broca-wire/src/role.rs:628–629`).

The implementation limits each begin to **67,108,864 bytes (64 MiB)**, each
session to **128 staging entries** and **512 MiB** staged, and the runner to
**4 GiB** staged (`crates/broca-core/src/media_uploads.rs:11–41,293–315,486–501`).
Append accepts at most **2,097,152 decoded bytes** per chunk
(`crates/broca-core/src/media_uploads.rs:374–383`,
`src/attachments.rs` of `cortexkit-role-llm-runner` 0.10.40).

Begin checks for a nonempty `mime`, not a MIME allowlist. On send, the runner
detects types from bytes: PNG, JPEG, GIF, WebP; PDF; WAV, FLAC, Ogg, AIFF, MP3,
AAC, MP4 audio; QuickTime, 3GPP, MP4 video, MPEG, FLV, WMV, WebM, and Matroska.
The media-store ceilings are **32 MiB for an image**, **50 MiB for a document
or audio file**, and **64 MiB for video**. The chosen model can be stricter
about both MIME and size; any reported model image limits are under
`session.head.input` (`crates/broca-core/src/media_validation.rs:9–16,59–115,149–150`,
`crates/broca-module/src/person_media.rs:59–79,108–156`,
`crates/broca-module/src/registry/media_head.rs:27`). The capture uses PNG and
JPEG and shows a staged PDF rejected by the image-only model at send, not at
begin.

## 2. A lost adopt reply

**Yes**, repeat the same `send_id`, plan and retention policy on the same
owner-bound session. The chat is keyed by the runner's resolved
`(project_root, harness, session)` bind identity, and `send_id` keys the adoption
receipt **within** that session, not across chats. A fresh transport request can
replay it; do not generate a different session ID or use the request correlation
ID as the adoption key. The receipt is written before the first reply. Reusing
that `send_id` with a different valid plan or retention policy returns
`send_id_reuse` with `detail.field: "plan"` or `"retention_policy"`, respectively.
The capture shows the exact reply replayed after reopen and both changed retries
refused (`crates/broca-protocol/src/session.rs:14–20`,
`crates/broca-module/src/store_actor/adopt.rs:19–64,118–132`,
`crates/broca-module-serve/src/serve_adopt.rs:180–187`).

## 3. A lost upload-begin reply

**No.** Begin takes only `mime`, `bytes`, and `sha256`; it creates a fresh
`upload_id` on every successful call, even for identical metadata. SHA-256
checks file integrity, not request identity. Status takes only the server's
`upload_id` on the same bound session; there is no lookup by digest or request
key. The capture opens an extra reservation before restart and repeats the same
begin after reopen. The retry returns a different ID. `{"sha256":…}` is
`invalid_params`; using the digest as `upload_id` returns `gone`. Looking up
each returned ID gives `open` with zero bytes, proving the original reservation
still exists but a caller missing its ID cannot recover it
(`src/attachments.rs` of `cortexkit-role-llm-runner` 0.10.40,
`crates/broca-core/src/media_uploads.rs:242–258,332–358,442–462`).

Retrying starts a new reservation and the unused original counts against the
staging quota until it expires (one hour from begin,
`crates/broca-core/src/media_uploads.rs:19–22,342–350`).

## 4. A refused media send does not consume its `send_id`

**Yes, the caller can send a different body under the same `send_id` after
this `media_unsupported` refusal.** On this idle session's first send, the
actor checks the media before either queuing it or starting a run; an error
returns before either branch (`crates/broca-module/src/store_actor/queued.rs:47–55,84–122`,
`crates/broca-module/src/store_actor.rs:4297–4343`). The test checks the WAL
for no `RunStart` or `QueuedSend` and directly checks the `SendId` index for
no entry (`crates/broca-session-store/src/idindex.rs:118–121,147–149`). The
wire capture shows `media_unsupported`, `session.send_status` returning
`unknown_send`, and the same `send_id: "first"` admitting a changed body with
PNG and JPEG in place of the PDF. This is a refusal **before admission**, not
a rule about changing the body of a send that was already queued or started.

## 5. Status and expiry of an uncommitted upload

With a known ID the capture shows `{"state":"open","received":0}` after
reopen: the empty reservation survived. If staging is missing or expired,
status returns `{"state":"gone","received":0}`. To record the expiry without
waiting for wall time, the test sets the persisted deadline of that one fixture
to the past and repeats the real status request
(`crates/broca-core/src/media_uploads.rs:242–261,442–462`).

**No uncommitted upload reaches a model or the chat.** A send attachment goes
through `read_committed`, which rejects an open ID as `upload_not_committed`
before reading any bytes into input (`crates/broca-module/src/person_media.rs:59–79`,
`crates/broca-core/src/media_uploads.rs:146–162`). The capture includes that
refusal. `OPEN_TTL_SECONDS` is **3,600 seconds from begin**; append does not
extend the deadline. The next begin omits expired entries from the inventory
and prunes them before applying the 128-entry limit
(`crates/broca-core/src/media_uploads.rs:19–22,212–223,299–315,342–350,374–416`).

## 6. Panel persona and tools must come from the adopt plan

**The scope-less inline `system` and `tools` send cannot be moved unchanged
behind an adopt-open.** Opening needs an attested owner on a plain scope (no
`flow_id` or `run_id`). The unscoped opening in the capture returns
`plan_drift`: no opening plan was applied to the unknown session
(`crates/broca-module/src/adopt.rs:73–81`,
`crates/broca-module/src/registry/adopt.rs:44–63`).

With the required scope, provide the persona through the adopt plan's
`system_text_items` and the tools (e.g. `submit`) through `tool_items` and
the corresponding composed provider, not through the first send. The first
run takes the frozen manifest's tools and prepends its system text. A
system message already identical to the frozen first system block can pass
the manifest equality check, but cannot supply a different persona
(`crates/broca-module/src/store_actor.rs:3049–3063,3097–3106`,
`crates/broca-module/src/plan_episode.rs:52–100`). The capture shows
`scoped_tools_require_plan` when sending both inline members without a plan
(`crates/broca-module/src/serve.rs:3217–3235`), and `open_failed` with the
frozen-plan explanation when sending just the differing inline system
(`crates/broca-module/src/serve.rs:3356–3360`,
`crates/broca-module/src/serve/admission_refusal.rs:142–145`).

It then shows the valid first send without either inline member, followed by
`run.admission` and `session.plan_view`. `run.admission` only exposes metadata,
not system text or tool definitions (`crates/broca-wire/src/lib.rs:910–921`).
The real `session.plan_view` reply exposes `system.text` and `tools` from the
applied plan (`crates/broca-module/src/store_plan_view.rs:52–94`); the test
checks both against what reaches the stand-in model. The successful fixture
uses the existing head plan's catalog-backed tools and system text.

## Reproduce the capture

Point `BROCA_ADOPT_OPEN_SAMPLES` to an output file and run the
`broca-module-serve` integration test
`adopt_open_uploads_survive_restart_and_reach_the_first_model_request`. The
remaining exchanges preserve v1's PNG/JPEG begin, append, commit and resumed
status, first send and admission, and the unknown-session, oversized-upload,
and unsupported-media refusals. The test asserts that the rendered model
request has the original bytes and MIME of both images in order.
