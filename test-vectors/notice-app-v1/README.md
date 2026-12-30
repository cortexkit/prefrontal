# Notice app samples

Requests and replies recorded from core's real handlers for the notice operations the Alfonso apps call. Agents send notices with their `notify` tool; the apps read and manage them with these operations. Each one needs the user's app route, the same admission as asks.

| File | What it holds |
|---|---|
| `notice-app.json` | `notice.list`, `notice.read`, `notice.dismiss`, `notice.mute` and `notice.unmute` request/reply pairs, including repeats, a resolved notice, a rate-limited notice, a read of everything up to a moment, and the refusals `notice.not_found`, `notice.mute_invalid`, `notice.cursor_invalid` and `invalid_params`. |
| `notice-watch.json` | `notice.watch`: the opening resync, then `changes` after a notice is sent, muted by prefix, and dismissed. |
| `notice-fleet-watch.json` | `fleet.status_watch` batches carrying `unreadNoticeCount` per head and fleet-wide: a full row, a patch, and a total-only change. |
| `notice-attachments.json` | One `notice.list` reply for a notice whose sender stored every attachment form `notify` accepts. `stored_attachments` holds what was stored, and the reply shows what the apps receive. |

## Reading the replies

- `notice.list` returns `{notices, mutes, nextCursor}`, newest change first. An omitted `limit` is 50, `0` counts as 1, and the maximum is 200. `nextCursor` is opaque and `null` on the last page. Dismissed and expired notices are left out.
- `notice.read` takes one notice (`noticeId`), or every unread notice up to a moment: `{"throughMs": <updatedAt of the newest one that the person saw>}` answers `{throughMs, readCount}`. Muted notices are read too, and a notice that arrives or changes later stays unread. Versions before 0.1.15 refuse this form with `notice.not_found` and change nothing.
- `notice.watch` has one entity, `"notices"`, whose row is the same page as `notice.list`. A mute and the `muted` flags it changes arrive together in one row.
- `prefixLabel` is a short readable name for a system key prefix, such as "stuck work". It is present on system notice rows and on prefix mute rows (`notice.mute`, and `mutes` in `notice.list` and `notice.watch`) when the prefix is a known one. Agent rows and unknown system prefixes omit it.
- `severity` is what was delivered and `requestedSeverity` what the sender asked for. They differ only when a rate limit applied, and `rateLimited` (`none`, `urgent_hourly`, `daily`) says which one.
- `body` is plain text.
- `attachments` is `null` or an array. Each entry is an object with exactly one of `url`, `path` or `artifact_id`, plus optional `title` and `mime`. Core serves this one shape whatever the sender stored: a bare string becomes `{url}` when it starts with `http://` or `https://`, `{artifact_id}` when it starts with `art_`, and `{path}` otherwise. An entry with none of the three is left out.
- Whether a pushed notice went to the desktop or the phone comes from `presence.delivery_get` with kind `notice` (id `notice-<id>`) or `notice_summary` (id `notice-summary`), not from these replies.

## Recorded placeholders

So the files don't change with how many commits a test made, the recorder writes every `seq`, `version` and `scope` value as `null`, writes string cursors as `null`, and replaces the incarnation with zeros and random agent ids with `agent_*`. Live replies carry the real values: `version` and `seq` are integers, and `incarnation` is the store's id. A decoder should keep reading them as numbers.

## Regenerating

From the repository root:

```sh
RECORD_NOTICE_APP_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/notice_app::tests/) | test(/notice_watch/)'
(cd test-vectors/notice-app-v1 && shasum -a 256 notice-app.json notice-watch.json notice-fleet-watch.json notice-attachments.json README.md > SHA256SUMS)
```

Verify with `shasum -a 256 -c SHA256SUMS` from this directory.
