# Operator content pages

These samples are for the desktop Artifacts view and other operator clients.
`artifact.list_for_user` returns `items`; `review.list_for_user` returns `reviews`.
Both accept optional `workspaceId`, `projectId`, and `agentId` filters (combined
with AND), a `limit` from 1 through 200 (default 50), and an opaque `cursor`.
Unknown IDs return an empty page. No agent ID is required for the fleet view.

Rows are globally newest first by creation timestamp and then ID, both descending.
Clients can group rows by `projectId`; the API does not reorder rows into groups.
Pass `nextCursor` back as `cursor` with the same filters and operation to continue.
A null `nextCursor` means the page is complete. Newer insertions between requests
do not move the continuation boundary. Cursors are versioned keysets, not offsets,
and are not credentials; every request is admitted independently.

Artifact rows include `artifact_id`, `title`, `mime`,
`byte_count`, `sealed`, `kind`, `owner_agent_id`, `project_id`, `created_at`, and
optional `digest` or `url`. Review rows keep the `review.list` fields: `id`,
`agentId`, `subject`, `askId`, `createdAtMs`, `updatedAtMs`, `rounds`, `notes`,
`openNotes`, `title`, `agentReplies`, and `lastAgentReplyAtMs`.
An artifact `subject` includes the artifact record's `mime` and `byte_count`
when available, even when that artifact is absent from the artifact list.
Artifact rows also carry `origin` and `copies`: the list shows each published
file or ask attachment once and leaves out the copies core makes for page
bundles and review rounds unless the request passes `include: "all"`. See
`../artifacts-list-v1/README.md`. Every row in these samples is a published link,
so its `copies` names only itself.
Both add `agentId`, `agentName` (the registry display name), `projectId`, and
`projectRoot` (the first placement root), and `projectRoots` (all placement roots).
Project IDs and the first root can be null; `projectRoots` is empty if no placement
roots are available. No filesystem paths or new project catalog are inferred.

The admitted operator sees content owned by every agent in this core's identity
registry, including terminal agents. There is no separate human-user ownership
table in this store. Artifact projects are the projects stamped on the artifact;
review projects follow the agent's current registry project. Workspace filters
use the existing mirrored project placement, not an agent's stale stored
workspace. Projectless content uses its owner's effective workspace instead.

Only an unscoped operator route can call these operations: an attested paired
device (including the phone) or a local desktop with the Subconscious daemon's
`alfonso-desktop` stamp. Plain direct callers, scoped agents, and module callers
are refused even when their request claims operator identity.

Each operation has samples for the first page, continuation, each individual
filter, an empty result, and a refused agent caller. The test fixture uses two
projects and two agents with a creation-time tie so descending ID order is visible
across agents. Samples are exercised by the `content_lists` Rust tests.
