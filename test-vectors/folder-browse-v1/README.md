# Folder picker samples, v1

These request and reply frames come from the serving `folder.browse` handler on
a paired desktop route that the daemon stamped
(`reserved:callosum` with `peer_class: app`; a desktop carries no release-build
proof). Volume labels, home paths, and the fixture's
scratch ancestors are normalized; the folder names, response fields, and cursor
are recorded from the handler.

- `places.json` shows Home and a local drive.
- `folder-page.json` opens a folder and returns a continuation cursor.
- `folder-page-2.json` uses that cursor. The Unix fixture includes a folder link
  whose target has its own display name and canonical path.
- `protected-path.json` refuses a folder whose name matches a private-key rule.
- `windows-*` shows the same exchange on a Windows drive, including its label
  and Windows path spelling.

Verify using the platform's recorder test:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(=folder_browse_vectors_tests::folder_browse_vectors_match_real_serving_handler)'
```

Set `FOLDER_BROWSE_VECTOR_OUTPUT` to an absolute writable output directory to
regenerate the files for the running OS and their checksums. Copy the files back
here together. The recorder keeps the other platform's checksum rows intact.
