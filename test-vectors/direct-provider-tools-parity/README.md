# Direct provider parity for head tools

These fixtures compare the four tools as seen by a Third-Party Harness head
and a Model Runner head. The entries contain the serving module, the full
runner-visible catalog descriptor, and (for search) paired response bodies
for the same outcome before and after the change. `null` means the tool is
absent from that runner's plan. These are fixtures, not a live release capture.
The schema digest in each descriptor is the pin the runner uses to guard a
call against argument schema changes.

- `before.json` captures the old core descriptors produced from the vendored
  daemon Cerebellum fixture, the vendored Plexus code-search descriptor, and
  core's own web-search schema. Search bodies pass the scripted owner replies
  through the old head relay and its tool-result encoder. The old runner
  catalog excludes web search on Model Runner.
- `after.json` records the new owner plan items and their unchanged descriptors
  from production head composition. A fake provider port checks that each
  catalog request carries the head's scope reference (the authorized session)
  and epoch (which grant generation is current). It answers with the Cerebellum
  browser-and-computer recording or the matching Plexus composed-head reply.
  The search bodies are the owner replies the fixtures
  supply; no core renderer is applied. Web search uses the vendored Plexus
  tool-result fixtures. The code-search success and refusal are synthetic and
  the refusal's diagnostic is a stand-in, not provider or user data.

| Tool | Per-tool difference |
| --- | --- |
| `browser_use` | Core flattened root unions and computed its own schema digest. Cerebellum supplies its native flat schema and digest. Description, call modes and reply budget differ in the recordings. The action list depends on the owner build. |
| `computer_use` | As with browser, Cerebellum supplies its native flat schema and digest. Capability tags, call modes and reply budget differ. The captured action list contains only the fixture's stand-in action, not the release action list. |
| `web_search` | Plexus serves the tool on both runners. The Model Runner baseline has no `web_search`; the Third-Party Harness baseline has the core relay. Plexus supplies the schema that core previously froze. The recorded schema and digest are equal, but tags, description, call modes and semantics differ. Plexus returns its structured results and refusal fields rather than core's rendered `outcome`/`text` content. |
| `code_search` | Plexus supplies the descriptor, including its call modes and semantics. The recorded schema and digest are equal. The successful tool result already passed through; refusal no longer goes through core's normalization and diagnostic filtering. The paired refusal shows this difference. |

For all four tools, an enablement change takes effect on plan rebuild rather
than the next tool call. An owner that returns any unadmitted name fails
closed: the whole owner item is omitted, with no core relay fallback. The
conditional Cerebellum fallback for a catalog with no selection parameter
does not apply: the recorded owner accepts `params.tools` and `params.direct`,
so either tool can be omitted independently. A runner that supports optional
tool items may omit an admitted item if its fetch fails after preflight.

From the repository root, verify the recorded files with:

```sh
cargo nextest run --locked -p prefrontal-base --lib -E 'test(=fetch_plan::production::plexus_head_tests::direct_provider_head_parity_vectors_match_composed_catalogs)'
```

To regenerate `after.json` and `SHA256SUMS`, set
`UPDATE_DIRECT_PROVIDER_TOOLS_PARITY="$PWD/test-vectors/direct-provider-tools-parity"`
for the same test. The test always reads the checked-in `before.json` and does
not overwrite that baseline when regenerating.
