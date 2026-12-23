# `tool.catalog` v1 examples

These are real request/reply exchanges through Cerebellum's production frame
handler, after an accepted `route.bind` from `reserved:thalamus-harness` under
an authorized, Prefrontal-owned Head stamp. They were recorded from the macOS
test build with release keys unbound. The fixture configures a browser and
admits only `computer.wait` on the computer side: that action list is a stand-in,
not a release catalog. No desktop or browser is opened.

| File | Request in `arguments` | Reply |
| --- | --- | --- |
| `empty-direct.json` | Select `browser_use`, `computer_use`, and `ability_use` with `direct: []`. | A catalog with no direct tools. |
| `browser-direct.json` | Select the same tools with `direct: ["browser_use"]`. | A catalog with only `browser_use` and its capability guide. |
| `browser-and-computer-direct.json` | Select the same tools with `direct: ["browser_use", "computer_use"]`. | A catalog with both tools and their capability guides. `computer_use` lists only the fixture's stand-in action. |
| `digest-only.json` | Repeat the browser-only selection with `digest_only: true`. | Only `generation` and `catalog_digest` from that selection. |
| `preset-refused.json` | Ask for a named `preset`. | An `Error` frame with `invalid_request` for `preset`. |

`request` and `reply` each contain `body_utf8`, the exact UTF-8 bytes of the
frame body, and `wire_hex`, the hexadecimal encoding of the complete frame
(encoded header followed by body). Neither is produced by parsing and
reserializing the reply. The channel, epoch and correlation ID are fixture
values.

## Decode the shape, not the action lists

Tool presence, schema bytes, action enums and digests can vary by build,
platform and selected tools. Consumer tests should decode the reply shape
without pinning any action list from these examples. For current schemas or
digest pins, ask the provider that will serve the call.

- **`browser_use`:** The enum comes from admitted browser capabilities. macOS
  and Linux admit the configured browser without a review key; Windows needs
  `CEREBELLUM_WINDOWS_AGENT_BROWSER_REVIEW_REVISION` to include the tool and
  its action enum. `CEREBELLUM_LINUX_USER_BROWSER_REVIEW_REVISION` and
  `CEREBELLUM_WINDOWS_USER_BROWSER_REVIEW_REVISION` govern the live user-browser
  bridges, not catalog enum membership.
- **`computer_use`:** The enum comes from admitted computer action rows. The
  action vocabulary's SHA-256 must match the digests recorded in the manifest
  and source lock, and the build needs `CEREBELLUM_RELEASE_SIGNING_TOPOLOGY_REVISION`.
  - On macOS, `CEREBELLUM_APP_STATE_REVIEW_REVISION` affects `read_state`,
    `list_apps`, and `wait`; `CEREBELLUM_ELEMENT_ADDRESSED_REVIEW_REVISION`
    affects `press_element`, `press_point`, and `write_text`; `open_app` needs
    both. `CEREBELLUM_INPUT_REVIEW_REVISION`, `CEREBELLUM_ATTENDANCE_CONTRACT_OWNER`,
    and `CEREBELLUM_ATTENDANCE_CONTRACT_REVISION` affect `type` and `keys`. The
    last two name the module that owns the attendance schema the input dispatch
    gate reads, and that schema's revision.
    `CEREBELLUM_GLOBAL_DISPATCH_REVIEW_REVISION` and
    `CEREBELLUM_TAKEOVER_DISPATCH_REVIEW_REVISION` affect the `takeover_*` rows.
    `CEREBELLUM_TAKEOVER_POINTER_FRONTING_REVIEW_REVISION` also affects click
    and drag: the build withholds click and pointer-fronting drag when the
    platform lacks measurements confirming where a pressed mouse button is released.
  - On Windows, `CEREBELLUM_WINDOWS_APP_IDENTITY_REVIEW_REVISION` is required
    for catalog admission and `CEREBELLUM_WINDOWS_ACTUATION_REVIEW_REVISION`
    gates the platform's `wait` declaration. Review keys cannot enable rows
    the platform does not implement.
  - This provider version does not include `computer_use` in Linux
    `tool.catalog`, even when Linux computer rows are reviewed for dispatch.
- **`ability_use`:** The action field is a string, not a release-key-dependent
  enum. Actions depend on the named ability, not on this catalog.

## Check or regenerate

`SHA256SUMS` covers the four complete JSON files and this README, including their final newline. Verify a copied corpus with `shasum -a 256 -c SHA256SUMS` from this directory.

Run the drift test on macOS with release keys unset. It captures the current replies again and compares the sample files byte for byte. On other platforms it verifies the checksum list and file inventory without comparing different platform catalogs to these samples.

```sh
cargo test --locked -p cerebellum --test it tool_catalog::vectors::tool_catalog_vectors_match_production_and_checksums -- --exact
```

To deliberately update the samples, run the same command once on macOS with `CEREBELLUM_WRITE_TOOL_CATALOG_VECTORS=1`, then run it without that variable and review the wire diff.
