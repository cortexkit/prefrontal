# Tool views served for `ask`, v1

Byte-for-byte copies of the exact `tool.views` bodies prefrontal serves for
every `ask` pin it publishes. Occipital keeps one view per pin
it has seen and re-checks a re-served pin against the kept copy, so these
vectors let it compare without a live prefrontal.

| File | Served pin | Served `tool` |
| --- | --- | --- |
| `tp1-030bdd05.json` | `tp1:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1` | semantics 1, head schema before the read selectors, saved view (see below) |
| `tp1-59f71404.json` | `tp1:ask:59f71404a7805c902437657336bf911f29c4be7efff0deff9e182bb45788a29d:1` | semantics 1, head schema with the optional continuation `offset` |
| `tp1-7a2244db.json` | `tp1:ask:7a2244dbcff350adf2dabad9f354f7cba5b9e5633477317c448810a0dc4526cb:1` | semantics 1, head schema with supervisor actions |
| `tp1-9de1cd9f.json` | `tp1:ask:9de1cd9fe6983522685b17060de8ec70f227eafd3cbdb4237191f498f3a673fc:1` | semantics 1, head schema with the optional `entries` and `query` read inputs |
| `tp1-a7196294.json` | `tp1:ask:a7196294faa662ecca5ed170ab5645ac11a1d6c4ff1da24b00c75daaa72ea7c6:1` | semantics 1, worker schema |
| `tp1-b7730c6c.json` | `tp1:ask:b7730c6ca14ebce88fb13624c3c4f71e327a47aa29838c1ddb4aef7152fd1e1b:1` | semantics 1, head schema with the optional list cursor `after` |
| `tp1-95fbf787.json` | `tp1:ask:95fbf787b28a290b7244d6b17f37b5c30ba45b401a2f604f57c589417ab2b2eb:1` | semantics 1; optional `attachment` |
| `tp1-7d8adebd.json` | `tp1:ask:7d8adebdc4c5b8305bb17b2ab3cae9b38b0ba521729139ddc549c7c499fc7c5d:1` | semantics 1; optional `attachment` and `keep_others` |
| `tp1-8b330659.json` | `tp1:ask:8b330659c1bb6e39ce337544ea1a1e409240202c7c5a780f858e3ceb35cf87d7:1` | semantics 1; also `park`, `unpark`, `reopen` and the list filters `to`, `query` and `dismissed` |
| `tp1-e3ab43b4.json` | `tp1:ask:e3ab43b4e51860203db2688a813d6bbf4d5a8b590b011c16aeb7117ecdaad087:1` | semantics 1, older head schema |
| `tp2-030bdd05.json` | `tp2:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1` | version 1.0.0 (frozen) |
| `tp2-59f71404.json` | `tp2:ask:59f71404a7805c902437657336bf911f29c4be7efff0deff9e182bb45788a29d:1` | version 1.4.0 |
| `tp2-7a2244db.json` | `tp2:ask:7a2244dbcff350adf2dabad9f354f7cba5b9e5633477317c448810a0dc4526cb:1` | version 1.3.0 |
| `tp2-9de1cd9f.json` | `tp2:ask:9de1cd9fe6983522685b17060de8ec70f227eafd3cbdb4237191f498f3a673fc:1` | version 1.2.0 |
| `tp2-a7196294.json` | `tp2:ask:a7196294faa662ecca5ed170ab5645ac11a1d6c4ff1da24b00c75daaa72ea7c6:1` | version 1.0.0 |
| `tp2-b7730c6c.json` | `tp2:ask:b7730c6ca14ebce88fb13624c3c4f71e327a47aa29838c1ddb4aef7152fd1e1b:1` | version 1.5.1 |
| `tp2-95fbf787.json` | `tp2:ask:95fbf787b28a290b7244d6b17f37b5c30ba45b401a2f604f57c589417ab2b2eb:1` | version 1.6.0 |
| `tp2-7d8adebd.json` | `tp2:ask:7d8adebdc4c5b8305bb17b2ab3cae9b38b0ba521729139ddc549c7c499fc7c5d:1` | version 1.7.0 |
| `tp2-8b330659.json` | `tp2:ask:8b330659c1bb6e39ce337544ea1a1e409240202c7c5a780f858e3ceb35cf87d7:1` | version 1.8.0 |

The file name qualifies the 8-char schema-digest short with the pin family
because the same digest ships under both `tp1:` and `tp2:` encodings. The
current view uses `core.ask` record schema revision 3 and template revision 8
to show who was asked and who answered, without changing the tool's input
schema. It uses no reads and names the Occipital tool catalog `91c70fc8`.
The two `030bdd05` pins keep record schema revision 2 and template revision 6.
The `tp1:ask:030bdd05…:1` pin serves the saved `view` in `views/history.json`.
The `tp2:ask:030bdd05…:1` pin serves the same input schema, record schema, reads,
and template, but its per-wire override keeps version 1.0.0. Occipital does
not accept a version-only change even at a higher revision. The catalog's
shipped versions for that pin remain 1.0.0 and 1.1.0.
Each move to a new tool catalog must raise every revision above the one
Occipital kept, because Occipital replaces a kept view only at a higher
revision.

Producer: `answer_views` in
`crates/prefrontal-runners/src/forwarding_provider/tool_display.rs`, over the
view index in `tool_display/history.rs` built from
`crates/prefrontal-core-module/views/history.json` (per-pin schemas and view overrides),
`crates/prefrontal-core-module/views/ask.json` (the shared manifest), and
`crates/prefrontal-runners/src/forwarding_provider/shipped_pins.json` (which
tp2 pins ship and the default version served for each). The pinning test is
`ask_tool_view_vectors_pin_every_published_ask_pin` in
`tool_display/history/tests.rs`: it rebuilds each body through that path,
checks the compat surface field by field, and compares the bytes.

Canonical form: `serde_json` pretty output with sorted keys, UTF-8, one
trailing newline. `SHA256SUMS` covers every JSON file; check with:

```sh
cd test-vectors/tool-views-ask-v1 && shasum -a 256 -c SHA256SUMS
```

Regenerate from the repository root (writes the unfrozen JSON files and
`SHA256SUMS`; the test otherwise compares in memory and rejects extra `.json`
files). The frozen `tp2-030bdd05.json` is always compared, never regenerated;
update it by hand to the body Occipital will keep:

```sh
UPDATE_TOOL_VIEWS_ASK_VECTORS=1 cargo nextest run -p prefrontal-runners --lib -E 'test(/ask_tool_view_vectors/)'
```
