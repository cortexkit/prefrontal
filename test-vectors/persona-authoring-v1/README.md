# Persona authoring vectors

`save-ops.json` records management requests and their replies from the real
handler. The fixture runs the operations in a sequence so later requests can
name an earlier reply's digest. The case names are labels, not request keys.
The recorder replaces the random lineage ID with `<lineage>` and row timestamps
with `0`; persona digests, selector versions, and reply details are unchanged.

`persona.read` with `name` and `version` returns the whole content of an
installed catalog persona (`read-installed-catalog-persona`). `persona.save`
with `from` copies that persona. With `title`, `summary`, `prompt`, `body` and
`requires` next to `from` it saves the changed copy in the same step
(`fork-catalog-with-changes`); a request with only some of them is refused.

A refusal of these operations has exactly the members recorded here. An app that
also reads `causes` in its `detail` says so with `"clientFeatures": ["causes/v1"]`
in the request; it does that only with a computer that provides
`refusal-causes/v1`, because an older one refuses the member. It is no part of the
request: a retry with or without it is the same request, and the params that
`persona.request_status` gets don't have it (`unchanged-app-reads-causes` and
`dependency-missing-app-reads-causes` in `publish.json`).

`persona.request_status` checks the receipt for the exact save or delete
params, including the request key. `not_recorded` means no receipt was visible
when checked; the write can still commit later with the same key.

The recorder is `persona_authoring_samples_match_real_handlers`. To regenerate
the file, set `PERSONA_AUTHORING_VECTORS_OUTPUT` to an output path and run that
test. Run it without the variable to compare the handler replies with the file.

`preview.json` records `persona.preview` for a draft, a stored persona and a
named Alfonso, along with diagnostic and request-refusal cases. Successful
replies use a `$ref` into `vocabularies` to avoid repeating the same vocabulary
in every sample. The recorder checks that replies for the `head` target share
one vocabulary and replies for the `quick_session` target share another.
Successful replies also include `options` in compiled order. Besides each
effective declaration, an entry records `declared_by` (the package that first
declared it), `default_from` (the package whose default won), and `local`
(whether the authored layer declared it or overrode its default). Draft layers
are named `local:persona-<slug>`; stored previews use the stored package name.
Embedded bases use their canonical `@cortexkit/persona-base` or
`@cortexkit/persona-swe-head` package names. Unchanged stored previews derive
provenance from the stored body and source layers, never the currently installed
base. An option with no recoverable provenance has null `declared_by` and
`default_from` and `local: false`; a stored local declaration or override still
reports its stored `default_from` and `local: true` when its original declarer
is unknown.

Set `PERSONA_PREVIEW_VECTORS_OUTPUT` and run
`persona_preview_samples_match_real_handlers` to regenerate the file. Run the
same test without the variable to compare with the committed vectors.

`editor-contract.json` records the create, preview, edit and delete contract for
Desktop's editor: non-empty capability, skill and flow lists, exact and ranged
package pins, malformed-entry refusals, stale edits, version-scoped deletion,
and identical write retries. Successful preview replies use `$ref` into the
file's `vocabularies` map. Set `PERSONA_EDITOR_CONTRACT_VECTORS_OUTPUT` and run
`persona_editor_contract_samples_match_real_handlers` to regenerate the file.
Run it without the variable to compare with the committed vectors.

`folder-skills.json` records the skills portion of the Add list and the Fonso's
page, along with saving, reading and refusing to publish a private persona
that names folders. An Add row with `local: true` gives the skill name to write
in the entry as `pin.skill`; don't use the row's `id` for that. Add the chosen
`need` and, for a nonmandatory entry, `delivery`. No package requirement is
needed. The page after
saving also holds its `skillInventory`, with one folder that is there and one that
isn't (`never-here`). The recorder replaces per-home row ids and the inventory's
revision. Set
`PERSONA_FOLDER_SKILL_VECTORS_OUTPUT` and run
`persona_folder_skill_samples_match_real_handlers` to regenerate the file.

`save-for-agent.json` records `persona.save_for_agent`, which saves a private
persona and gives it to one Fonso in one step. It takes the members of
`persona.save`, `agent_id`, and `apply` (`now`, or `next_refresh` when absent).

- If the save or the assignment is refused, neither happens (`refused-assignment`,
  `list-after-refusal`). The codes are those of `persona.save` and
  `agent.set_persona`.
- The Fonso keeps the abilities it chose itself if the saved persona is a copy or
  an edit of the one it has (`page-before`, `page-after`). A choice of an ability
  that the new persona can't offer goes. With any other persona all of them go,
  as with `agent.set_persona`.
- The reply is that of `persona.save` with `agent: {agent_id, persona, plan_sent}`.
  If the chat couldn't take the persona, that is no error: the reply also has
  `chat: {code}` (`chat-not-reached`), and the chat gets the persona later.
- A repeat with the same key changes nothing and answers the same (`repeat`). If
  the chat hadn't got the persona yet, the repeat tries again and answers what
  became of it. `persona.request_status` answers with the latest of these replies
  (`request-status`).

The two pages are answers of `agent.configuration` without `skillInventory`.
Set `PERSONA_SAVE_FOR_AGENT_VECTORS_OUTPUT` and run
`persona_save_for_agent_samples_match_real_handlers` to regenerate the file. Run
the same test without the variable to compare with the committed vectors.

A saved persona names the versions installed at that moment, and any installed
version counts later: an update of its base, a flow or a skill doesn't take the
persona away, and the next edit takes the versions installed then. A published
persona accepts compatible versions (`^`). `catalog_read_pending` means that the
list of installed automations hasn't been read since the start. Nothing was
written; send the same request again after `retry_after_ms`.

A persona that a person built on an installed persona takes over that persona's
compatible updates by itself. The person's text stays as it is, and what used
the previous version uses the new one, as after an edit. `persona.read` and
`persona.list` mark such a version with `renewed: true` (`read-renewed`); the
field is absent otherwise. A save on the digest that was open before the update
is an edit of the renewed version (`edit-opened-before-renewal`). Only a version
that a person saved makes an older digest stale. The answers of `persona.save`,
`persona.delete` and `persona.request_status` and a row's `source` don't mention
the update.

An update that can't be taken over without the person leaves the persona as it
is. Its latest row in `persona.list` then has
`update: {package, from, to, reason}` (`list-after-base-updates`): `package` is
the persona it builds on, `from` and `to` are the version it was compiled with
and the installed one. `reason` is `major_version`, or the code of the refusal
that a save of the unchanged content gives now. The field is absent when there
is nothing to do.

A save of the unchanged content is enough for `major_version`: it compiles the
content with the installed versions and answers with the new version. For any
other `reason` it answers with that refusal and writes nothing. Without a waiting
update, a save of the unchanged content writes nothing and answers with the
version it was sent for. Until such a save, `persona.preview` of the unchanged
content shows the stored version, without the update.

`publish.json` records `persona.publish_prepare` for the desktop and paired
phone routes. The recorder replaces the scratch data directory in `path` with
`/data`; the preview is the manifest written to `ck.json`. It also checks the
on-disk release and reloads a prepared fork through the catalog reader. Set
`PERSONA_PUBLISH_VECTORS_OUTPUT` and run `persona_publish_samples_match_real_handlers`
to regenerate the file. The prepare call writes the folder but does not publish
it or produce a catalog approval card.

**What changed** (`persona-release-changes/v1`; check for it first, because an
older core refuses the member). An app sends `changes`, the entries for this
version: 1 to 10 texts of 1 to 200 characters, plain text without links. The
core writes the package's `CHANGELOG.md` from them, puts the entries of the
earlier versions behind, and answers with the whole of it in `changelog`, newest
version first (`changes`, `changes-carried-forward`). `files` in the preview
lists the file with its digest, so an approval covers exactly these notes.

- `changes: []` means that the person wrote nothing. For a first release that
  is fine and gives no file. For a later one it is refused with `release_invalid`
  and `{field: "changes", reason: "missing"}` (`changes-missing`).
- An entry that the Catalog would refuse is named by its place:
  `{field: "changes[1]", reason: "text_not_plain"}` (`changes-not-plain`). The
  other reasons are `entry` (empty or too long) and, for the whole list,
  `too_many_entries`. Spaces around an entry are removed.
- Without the member a release has no changelog. The Catalog will refuse such a
  package from its second release on.

After running the recorders, refresh the checksum manifest in the output
directory with `sha256sum editor-contract.json folder-skills.json preview.json publish.json save-for-agent.json save-ops.json > SHA256SUMS`.
