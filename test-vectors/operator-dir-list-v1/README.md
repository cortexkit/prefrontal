# Operator directory listing v1 served vectors

These vectors record core's `operator.dir_list` query through the same
route-aware adapter and result/error serializers as `operator.file_read`. The
samples use an attested `fed-phone:operator-file-fixture` route. The file reader's
paired desktop and attested local desktop routes are also admitted; unadmitted
callers receive `caller_not_phone`.

Each JSON file has `request` (method, params and route) and `reply` (the compact
JSON envelope string). `$FIXTURE_ROOT` expands to the synthetic scratch directory
before dispatch. For successful replies the test checks that `result.path` is
the canonical absolute directory, then replaces its scratch prefix with
`$FIXTURE_ROOT` for portability. Nothing else in the reply is rewritten.

## Wire contract

- Request: `{ "path": "/absolute/folder", "limit": 500 }`. `limit` is optional
  and must be an integer from 1 to 500; the default is 500. Like file reads,
  the query ignores `harness`, `session`, `sessionId` and `callerDirectory`.
  Other unknown fields and an invalid `limit` get `invalid_params`.
- Successful result: `{ "path": "/resolved/folder", "entries": [...],
  "total": 4, "truncated": false }`. Each entry has `name`, `kind` (`file` or
  `folder`) and `modifiedMs` (epoch milliseconds). Only files have `size`
  (bytes). Symlinks use their own name and the target's metadata.
- Only immediate children are listed. Dot names, denied aliases or targets,
  non-UTF-8 paths, broken links and special files are excluded from the entries
  and from `total`. No file contents are read.
- Folders sort before files, then by ASCII case-insensitive name, breaking ties
  by exact name. `total` counts all eligible entries, including those beyond
  `limit`; `truncated` means more entries were eligible than returned.
- An existing non-directory is `not_a_folder`; a missing folder or a path below
  a non-directory is `file_missing`. The same path rules as file reads reject
  relative paths (`path_not_absolute`) and protected or non-UTF-8 paths
  (`path_denied`). Clients should use refusal codes, not message text.

## Cases and verification

- `list-normal`: synthetic `field-notes` containing `archive`, `Drafts`,
  `alpha.txt` (three bytes) and `Zebra.txt` (five bytes), all with modification
  time 1700000000123 ms. `.scratch` and `discard.pem` do not appear or count.
- `list-truncated`: the same folder with `limit: 1`; only `archive` is returned.
- `refusal-*.json`: each refusal code, including separate cases for an invalid
  limit, an unknown field, and a missing path beneath a regular file.

Run from the repository root, serializing cargo invocations:

```sh
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 UPDATE_OPERATOR_DIR_LIST_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/operator_file_dir_list_vectors_match_phone_route_dispatch/)'
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/operator_file/)'
(cd test-vectors/operator-dir-list-v1 && sha256sum -c SHA256SUMS)
```

The normal test compares the recorded JSON and SHA256SUMS without writing files.
Update mode records the same handler replies. SHA256SUMS covers the JSON vectors,
not the README or the checksum file itself.
