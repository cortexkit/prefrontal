# Module notices v1

These samples come from the real management handler, notice app read/mute handlers,
push plaintext builder, and notice watch route. Three modules are
admitted: `reserved:callosum`, shown as Connected Devices, `reserved:insula`, shown as Usage Limits,
and `reserved:cerebellum`, shown as CortexKit because it reports the operating system's permission
windows for the whole installation.
Module post accepts snake_case `client_id`; resolve takes `key` and optional
`resolution`. The send reply is exactly notify's `id`, `outcome`, `rateLimited`,
and `deliveredSeverity` reply.

- `module-notice.json`: new post, keyed update, first-client replay after update,
  non-allowlisted refusal, notice.list, single-notice push plaintext, notice.mute,
  list with a module mute, and resolution.
- `notice-watch.json`: initial resync and module notice, mute, and resolution changes.
- `SHA256SUMS`: hashes of both JSON captures.

Attribution uses existing fields, not a new wire member: `senderKind: "module"`
and `senderId: "reserved:callosum"` in notice.list notices and mutes, notice.mute
replies, and notice.watch's embedded list pages; single-notice push plaintext uses
`sender.kind`, `sender.id`, and `sender.name`, here `Connected Devices`. Titles and resolutions are synthetic sample text. Push summaries carry senderNames, not sender
kinds. Fleet reads/watches and agent views carry counts, not sender fields;
module notices count toward the fleet total but have no subject agent.

The operation/app/push capture uses a fixed clock (1700000000000) and a fresh
database's real numeric ids. The watch capture replaces wall-clock timestamp
fields with that same time and its random process incarnation with 32 zeroes.
No content, lifecycle state, severity, row id, or sender is normalized.

Regenerate with `RECORD_MODULE_NOTICE_SAMPLES=1 cargo nextest run --locked -p
prefrontal-core-module --test it --bin ck-prefrontal -E
'test(/module_notice.*sample/)'`, returning both JSON files when run remotely.
Then hash both JSON files with SHA-256 and run the filtered tests without the
recording variable to check the committed captures.
