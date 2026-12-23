# Recorded harness move onto broca

These are frame bodies from a synthetic import and send in the broca serve test. The export has
both a split tool result and a dropped row. The sidecar names a folded Claude Code row as well.
The recorded paths point into a synthetic test directory, not a live store. To replay an import,
write `opencode2-export.json` and `source-map.json` under your import root and change the paths in
the import request. SHA-256 covers the file contents, not their paths.

- **Magic Context:** Decode `sealed-list.json` with `ck-mc move-in`'s request decoder. The bare
  `harness_move.list_page.{first,middle,last}.reply.json` bodies supply byte pages of that file.
  Base64-decode each `data_base64` and concatenate in order; the result hashes to the `sha256`
  inside `session.import.sealed.reply.json`. The page reader can also decode the `.unknown`,
  `.released` and `.started` errors and `compaction-runner.wrong_reader.error.json`.
- **Prefrontal:** Decode the `session.import.sealed` request and reply (the reply has the normal
  `result` envelope), `session.install_view.checked` and `.wrong_checkpoint`, and
  `session.send.{matching_move,other_model,other_variant,other_preset}`. The failed imports
  show changed `move_list` payloads and invalid source-map joins.

`SHA256SUMS` covers the samples and this README.
