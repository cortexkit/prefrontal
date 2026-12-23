# `plugin_access_changed` v1 event bodies

Service Connections' real handler sends the body of `plugin_access_changed`
with optional `title` and `summary` strings beside `state`. Both are left out
when blank, and both are dropped when the body would pass the bus's
4,096-byte limit. A revoke after an uninstall still carries them.

- `body-titled.json`: the body as Service Connections sends it for a grant,
  byte for byte, except that the agent id the sample elided is the one in
  `plugin-access-v1/switch.json`.
- `body-bare.json`: the same grant with neither `title` nor `summary`.
- `notice-publish.json`: the publisher's synthetic broker capture on the saved
  EVENT subject, including the original payload bytes and headers. The capture
  redacts the message ID and predates `grant_instance`.
- `grant-instances.json`: recorded grant, revoke, regrant and shared-module
  revoke/restore publications with their corresponding `plugin_access.get`
  replies. The same-grant reread did not publish another event.
- `offer-change-publish.json`: recorded publication for a tool-offer change,
  not a new grant. Both newer captures normalize message IDs to `<message-id>`.

The two newer captures come from Service Connections' own tests, which start
with an empty temporary database and an invented agent. The `grant_instance`
values are generated in that database; no real account or connection is behind
them.
