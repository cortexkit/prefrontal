# Tool catalog wire vectors

The vendored `plan-reader-*` and `preflight-*` pairs are Plexus handler-test
fixtures. Their paired replies contain the exact JSON bytes Plexus served.

The `composed-head-*` pairs are Prefrontal composition fixtures, not Plexus
owner recordings. The requests pin the runner-visible capability selections;
the replies use the unchanged descriptors from the captured
`../live-presets-1124/plexus/head.reply.json`, restricted to those selections.
They omit generation and catalog digest, which weren't recorded for these
specific parameter combinations. The Model Runner pair represents a plan that
admits only `code_search`; either runner can now request both searches, as in
the Third-Party Harness pair. The code-only request names `tools`, because
Plexus ignores `capabilities` and serves both searches to the head preset unless
`tools` names a narrower selection.
