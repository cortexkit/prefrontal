# Plexus plugin access v1

`list.json` and `switch.json` are byte-for-byte copies of Plexus's real-handler
samples in `crates/plexus-module/tests/fixtures/plugin-access-v1/`. Their checksums
come from the same directory's `SHA256SUMS`.

The app-operation tests play the Plexus replies through Prefrontal's client
decoder and record Prefrontal's own responses in `agent-configuration-v1`.

The files are pinned at Plexus tag `plugin-access-v1.1`: `list.json` rows carry `tag`, the
plugin capability tag a plugin's tools are served under. A row without `tag` (a legacy
install) is listed but never authorizes plugin tools.
