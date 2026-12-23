# Archived agent location samples v1.18

Pinned from Entorhinal's `agent-sessions-v1.18` tag
(`test-vectors/agent-sessions-v1/`). The three files are byte-identical to
the tag; verify with `shasum -a 256 -c SHA256SUMS` from this directory.

Archived location entries carry two members the older samples lack:
`archived_on` (the 32-hex machine id of the computer that wrote the archive)
and `archived_on_name` (that computer's name, or null when unknown). Both appear only
when `status` is `archived`. Prefrontal's readers ignore them and keep
reading `archived` as away: `agent.where` decodes through
`entorhinal_sessions.rs` (`AgentWhereReply`), while `agent.where_many` and
the watch's `where` entries decode through `entorhinal_residence.rs`
(`WhereEntry` / `WhereManyReply`).

Upstream digests from the tag's `SHA256SUMS`:

- `where-archived.json`: `d2597648a3618289a8aa819f338117827ae261213657677dc355f843b08cf160`
- `where-many-archived.json`: `f9a481e446dd06aa1e377b47a2191fe6099e69cd4e82ab2eca1970f7ee59ad53`
- `where-archived-cut.json`: `22ceacf52c5057a742bf8f090fa98d6f7040cd78db20838547117a9c76937544`

`where-archived.json` names an archive with no cut (`archived_on` set,
`archived_on_name` null). `where-many-archived.json` puts that archived
location first, followed by confirmed `held_here` and `held_elsewhere` rows.
`where-archived-cut.json` seals the archive with the move-export `cut_id` equal
to the `archive_id`, meaning this computer sealed the archive at export. Its
`archived_on_name` names the writing computer, `Workshop machine`.
