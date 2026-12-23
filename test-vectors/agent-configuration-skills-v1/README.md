# The skill list in a Fonso's configuration

Replies from `agent.configuration.read` with a `skillInventory`, served by the real handler to a local desktop and to a paired phone. Row ids and revisions are replaced with fixed values, because the real ones depend on folder paths. All skills, plugins and folders are fictional.

`skillInventory` is the list for apps that know it. `skills` and `other.skills` stay for older apps. When two skills there would share an id, the second one carries its id from `skillInventory`.

- `skills`: every source readable and nothing chosen yet. It has a skill the persona requires, one the persona names that isn't installed (`reasonCode: not_installed`, nothing to choose), one installed from GitHub, two skills with the same title from different sources, and a plugin's guide and ordinary skill.
- `skills_chosen`: the same list after four saved choices: two pinned, one search and one off.
- `skills_chosen_paired`: the same read from a paired phone. The reply is identical.
- `skills_plugin_unread`: Service Connections answered but couldn't read the plugin's package.
- `skills_connections_down`: Service Connections didn't answer.

`manifest.json` lists every file in this folder with its cases in the order they were recorded. `SKILL-SAVES.md` describes `skill-saves.json`.

## Changes, refusals, hints and lookups

`skill-changes.json` follows one Fonso from its first page through saves, a restart and a plugin that can't be read. It uses the same skills and row ids as `samples.json`. Its revisions start with `b`, so none matches a revision in the other file. Replay its cases in the order of `manifest.json`. Every `skillInventoryRevision` in a save comes from a page recorded before it. A case with `tool` in its request is the Fonso's own `knowhow` call; the others are what the apps send.

- `before_changes`: nothing saved. The required skill is in the prompt.
- `watch_unchanged`: the watch checked again and the page was the same, so it sent nothing (`changed: null`).
- `watch_new_skill`, `after_new_skill`: a new folder in the shared skills. Only `skillInventory.revision` and the list change; the configuration `revision` stays.
- `save_mixed`: two pins, an option and a flow in one save from the phone. `save_mixed_replayed_later` sends the same request after a newer save and a restart, as an app does that never got the reply. It gets the original `revision` and changes nothing. `save_with_used_key` puts a different change under the same key.
- `waiting_for_prompt`, `watch_prompt_applied`, `prompt_applied`: the pins are saved, then reach the prompt the Fonso runs with. Neither revision changes when they do, only `pinState`, so read again after every hint.
- `lookup_by_name`, `lookup_by_id`, `lookup_by_reference`: three names of one skill open the same text. `lookup_second_copy` opens the shared copy of a skill whose plain name opens the project's. `lookup_plugin_guide` opens a plugin's guide.
- `save_turned_off`, `waiting_for_removal`, `lookup_turned_off`: turned off, the skill can't be opened any more, although the running prompt still names it (`pending_remove`). `watch_removal_applied` follows once a new prompt is applied.
- `save_option_only`: a save without a skill needs no `skillInventoryRevision`.
- `save_required_skill`, `save_after_source_changed`, `save_unavailable_skill`: one bad skill change refuses the whole save, including its option and flow.
- `watch_plugin_changed`, `plugin_changed`: the plugin's skills have a new revision and look the same. `save_read_again` sends the refused changes again with the page's new revision, and `after_reset` shows the skill back at its default.
- `watch_source_unavailable`, `source_unavailable`, `lookup_unavailable`: Service Connections can't read the plugin's package. `save_while_partial` still saves another skill. `watch_source_back`: the package can be read again, and the guide's pin applies as before.

To record the samples again from the repository root:

```sh
UPDATE_AGENT_CONFIGURATION_SKILLS_VECTORS=$PWD/test-vectors/agent-configuration-skills-v1 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/skill_inventory_read_samples/)'
UPDATE_AGENT_CONFIGURATION_SKILL_CHANGES_VECTORS=$PWD/test-vectors/agent-configuration-skills-v1 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/skill_inventory_change_samples/)'
```
