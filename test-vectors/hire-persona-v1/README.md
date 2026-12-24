# Hire persona samples

These samples come from the hire tool and the app hire and Ask handlers. The desktop and
phone see the same composed persona proposal, with its requested configuration
changes and a Markdown attachment. `title` on `hireDecision.configuration` entries
is opt-in: a reader gets it only by naming `hire-change-titles` in `clientFeatures`
on `ask.get`, `ask.list_pending_for_user` or `ask.watch_pending_for_user`. Readers
without it get the exact pre-change bytes, because older iPhones reject extra members
on a change entry. When served, `title` is the display name `agent.configuration`
shows for that item, frozen at proposal; the `hire` reply, `context`, stored
parameters and `agent.hire` never carry it. `read-persona-markdown` reads the attachment
through the app operation; its digest covers the exact prompt saved on approval.
The `configuration-untitled-*` and `configuration-titles-*` samples record both
forms on the same 4-item proposal (a capability, a flow, a workspace skill and one
item without a known title, which never has `title`), pending and answered on desktop
and phone. The pending list and pending watch apply the same `clientFeatures` gate.
`configuration-titles-legacy-ask` asks for titles on a proposal from before they were
stored and still gets none.
The catalog hire samples show a head's proposal, the Entorhinal install review
v2 and its picks on the hire card, and the approval that submits those picks.
Other samples show a missing or invalid pick, an untrusted publisher, an
already-installed persona in a direct app hire, and an invalid composed persona.

`catalog-workspace-head-installed` shows a workspace head starting with an
installed persona. `catalog-workspace-head-proposal` shows the install review
for a proposed workspace head whose persona is not installed. Its title appears
with the scoped package name. Direct workspace installs are recorded in
`../hire-app-v1/`.

Removing the old workspace role section changes the digest of a composed persona
that extends a built-in template. The hire and approval reply shapes are unchanged.

A private selector uses `{package, version}`, where `version` is the package
digest. Without `version`, the hire uses the latest version of the only
lineage of that name that still holds a version on the computer. A lineage is
the series of versions of one persona. `private-name-changed` shows a
refusal when a card's expected digest is no longer the latest. An explicit
digest still selects its stored version.

For `private_persona_missing`, the reply includes either `package` (a missing
name) or `digest` (a missing or mismatched digest). For
`hire_local_persona_ambiguous`, `digests` lists the latest digest of each
matching lineage. These keys are separate from the human-readable `detail`.
`compose-message-tool` shows the refusal for a newly authored message-tool option.

Request, artifact and session IDs are synthetic. Verify the samples with:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(/hire_persona_samples_match_real_handlers|hire_private_dependency_sample_matches_real_handler/)'
```

Set `UPDATE_HIRE_PERSONA_VECTORS=1` to regenerate the JSON and its checksum.
For a read-only checkout, also set `HIRE_PERSONA_VECTORS_OUTPUT_DIR` to a writable directory.
