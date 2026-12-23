# Paired app purpose and persona edits

These samples are captured from Prefrontal's real management handler on the
computer that holds the Fonso. Desktop calls that computer through Callosum as
an attested paired app. The provider-side route uses Callosum's reserved
principal (`reserved:callosum`) and a `fed-app:<fingerprint>` harness. That is
not the local desktop route: a desktop build on this computer is admitted only
after the daemon stamps the route as the trusted desktop app. `route.class` is
the class in the harness (`app` or `computer`).

Each JSON file is one call. It holds the request, the route class used, and
the exact reply body. `frame` is `response` for a result and `error` for a
refusal. The agent ids are fixed stand-ins, not copied from a live store.
`SHA256SUMS` pins the captured JSON.

- `agent.set_purpose.json` sets a purpose on a Fonso held on this computer.
- `agent.set_purpose.agent_not_found.json` is the refusal when no live Fonso
  has that id here.
- `agent.persona_choices.json` lists the personas that Fonso can run. The
  choices read names the Fonso as `agentId`; the two edits name it as
  `agent_id`. The installed default appears under its catalog package ID,
  `@cortexkit/persona-swe-head`.
- `agent.set_persona.json` selects that persona using the legacy `swe-head`
  alias, which the handler still accepts and echoes in the write reply. The
  request omits `apply`, which the handler treats as `next_refresh`. Desktop always
  sends one of the two explicit `apply` values below; this omitted form is
  only the handler default. The fixture has no runner session attached, so
  `plan_sent` is false.
- `agent.set_persona.next_refresh.json` is that selection with explicit
  `apply: "next_refresh"`. The persona is stored for the head's next plan
  rebuild, and `plan_sent` is false.
- `agent.set_persona.now.json` is that selection with explicit `apply: "now"`.
  `now` asks a runner that has already taken this head's session to apply the
  new plan immediately. This fixture has no runner hosting the head, so the
  handler does not refuse and does not send a plan: it stores the persona and
  returns the same result, with `plan_sent` false.
- `agent.set_persona.agent_not_head.json` is the refusal when that id is not a
  head held on this computer.
- `*.refused-computer.json` repeats `agent.set_purpose`, `agent.persona_choices`,
  and the omitted-apply `agent.set_persona` on an attested `fed-computer:`
  route. A paired computer is not admitted, so the handler never looks the
  Fonso up. The explicit `apply` samples are app-route captures only.

## Reproduce

From the repository root:

```sh
UPDATE_PAIRED_APP_AGENT_EDITS_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal \
  -E 'test(/paired_app_agent_edits_vectors_match_real_handlers/)'
cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal \
  -E 'test(/paired_app_agent_edits_vectors_match_real_handlers/)'
(cd test-vectors/paired-app-agent-edits-v1 && sha256sum -c SHA256SUMS)
```

For a remote capture, also set `PAIRED_APP_AGENT_EDITS_VECTORS_OUTPUT` to an
untracked directory. A relative path is from the repository root. Copy that
directory's JSON files and `SHA256SUMS` back.
Without the update flag, the test compares every captured JSON file and
`SHA256SUMS` byte for byte.
