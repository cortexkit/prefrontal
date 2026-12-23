# App command registry v2

`registry.json` lists the host's commands in order. `operation` there is the
host effect class. The package binds its own operation name and joins the
registry on (`platform`, `app`, `command`); `outside` must agree. `card` is
host-only: `none` files no action card, and `email_rules` uses a Block, a
covering allow, or a once card, in that order. A package cannot declare `card`.

Use the [v1 rules](../app-commands-v1/README.md) with these changes:

- The command count is one or two. Validate each entry in wire order using
  v1's member and registry checks, then refuse a repeated command triple at
  that entry's `/command` with `binding_duplicate`.
- After generic platform validation, check that the operation count equals
  the entry count. Check bindings in entry order: an unknown operation is
  `value_unknown` and a repeated operation binding is `binding_duplicate`,
  both at the entry's `/operation`. Then check that each operation is acting
  (at `/operations/<j>/acts`), the platform count, the `macos` requirement,
  and the usual installed name restrictions, in that order.
- The built-in reader alone accepts the compiled-in `mail_drafts` manifest
  with command declarations. Review and file loaders refuse its root
  `namespace`. For ordinary review manifests, installed loaders still refuse
  `/reach/app_commands`. The archive reader delegates to the bytes loader and
  uses `ability.json` in place of its empty root pointer.
- `from` is optional, not nullable. Its type check follows `body` and its
  grammar check follows all other value checks. It is an eligible bare
  address under the same grammar as `to`, and it may appear in `to` as well.

Manifest cases pair `input.json` with a synthetic catalog `ck.json`, which
records the manifest's raw SHA-256 digest and byte length. The two positive
join cases reuse those manifests. The Send
case deliberately binds an operation named `deliver`, not `send`. The
built-in case records the manifest, parsed bindings, host join and refusal
pairs; it also pins the unchanged compiled-in Mail reader's namespace and
digests. Each draft case is replayed through `create_draft` and `send`.

`SHA256SUMS` pins the bytes of this corpus, including the case inventory. The
v1 corpus stays untouched; its duplicate-list refusal is superseded by v2's
`binding_duplicate` for those same bytes.
