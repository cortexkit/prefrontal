# Persona flow operations (v1)

These are requests and replies from prefrontal-core's management surface,
captured by `persona_flows_vectors_match_real_serving_handler`. Each JSON file
contains `route`, `request`, `frame` (`response` or `error`), and `reply`.
The sample route has the daemon's `alfonso-desktop` operator-app stamp, except where
deliberately omitted. Agent, persona and package names are synthetic. The test
seeds stored Basal receipts; it does not connect to a live Basal.

`persona.flows.list` accepts `agent` as a stable id or a live name. It returns
the active persona's id and source revision SHA-256, or `persona: null` if
there is no active revision. `flows` lists the current declarations in package
order. A per-agent override does not remove a declaration from the list.
Rows with a Catalog package name carry the mapped `template_id`; plain-package
rows omit it because their package is already the template id.
Each row carries `need` (`mandatory` or `optional`) from the configured persona;
recommended flows are switchable and use `optional` here. `can_turn_on` and
`can_turn_off` describe the available switch for the copy's current state.
Mandatory flows cannot be turned off, even when they were disabled before the
persona made them mandatory. If the configured persona cannot be resolved, the
list conservatively reports `mandatory` and disables the Turn off action.
Instance rows carry `flow_ids`, an array containing the confirmed per-Fonso
copy if it is not marked removed, or the owned, unexpired bound copy whose
version and parameters match the declaration and the Fonso's current project.
The array is empty if no such copy exists; template-only rows omit the member.
The ids describe confirmed copies, not the current setup status, and never
include copies the Fonso made separately.
A `pin_version` override is refused with `pin_not_supported` for every flow.

## Catalog flows

A persona from the Catalog, and a person's own persona built on one, list their
flows by Catalog package name. These rows show what `agent.configuration` shows
for the same Fonso, read from the same state, so the two never disagree. They
come from the configured persona, also before its first plan is applied
(`persona` is then `null`). They differ from other rows in this:

- `declared_version` is always 0, because a Catalog version isn't a number. The
  optional member `package_version` carries the version active on this computer
  as a string. It is missing while the package isn't installed here, and on
  every other row.
- `pinned_version` is always null.
- `state` follows the person's choice and Automations' last answer. `off`: the
  flow isn't wanted, because the person turned it off or never turned on an
  optional one; `off` is true exactly then. `on`: the copy is confirmed.
  `pending`: `reason` is `pending` while the copy waits for approval, and
  `awaiting_confirmation` until Automations has answered. `error`: `reason` is
  `not_installed`, `declined`, or the code Automations refused with.
- A flow that Automations serves only as a template has `kind: "template"`,
  state `on` and no `flow_ids`. The person can still turn it off.
- A flow that an ability of the Fonso brings has neither switch.
- While the configured persona can't be resolved, the rows come from the active
  revision, with `need: "mandatory"` and no switches.

`persona.flows.override` accepts such a row's `package` or `template_id`.
`disabled: true` and `clear: true` make the same change as `agent.configure`
with `checked` false or true for that one flow: they save the person's choice
and raise the configuration's revision. They need a route that may call
`agent.configure`, and give its refusals. A mandatory flow is still refused
with `flow_mandatory`. The reply's `flows` holds only the changed flow.

## Samples

- `list.json`: mandatory and optional automatic copies, each shown both on and
  off, a confirmed project-bound copy, a setup waiting for approval (`pending`),
  and a registered template-only row. `error` means the stored state
  records a refusal or conflict. Read `reason` for the stored code or why work is pending.
- `override-disable.json` and `list-after-disable.json`: `disabled: true`
  queues removal and makes `off` true immediately. The read still shows the
  copy id while the confirmed copy is not marked removed.
- `override-clear.json` and `list-after-clear.json`: `clear: true` removes the
  override, including a version pin if there was one. Here the removal has
  been confirmed, so the instance is pending until Basal confirms the ensure.
- `list-catalog.json`: a Catalog persona's flows: on, pending, off, a package
  that isn't installed, a refused setup and a template. `list-private.json`: the
  same for a private persona built on it, with one more flow that Automations
  hasn't answered for.
- `override-catalog-disable.json`, `list-catalog-after-disable.json`,
  `override-catalog-clear.json` and `list-catalog-after-clear.json`: the switch
  of a Catalog flow. The list shows the copy's last confirmed state, so a flow
  turned on again shows `on` while its copy hasn't been removed yet.
- `refused-catalog-mandatory-flow.json` and `refused-catalog-pin.json`: a
  mandatory Catalog flow can't be turned off, and no flow can be pinned.
- `refused-unknown-agent.json` and `refused-unknown-package.json`: the agent
  cannot be resolved, or the package has no per-agent instance to override
  (`flow_instance_unknown`).
- `refused-mandatory-flow.json`: the persona declares the flow mandatory, so
  a disable request is refused with `flow_mandatory`.
- `refused-unauthorized.json`: a route with no daemon-attested Desktop identity
  cannot list someone else's flows (`unauthorized`).
- `refused-unauthorized-override.json`: a plain connection cannot change flow
  overrides (`plain_connection_refused`). Clients should read the error code,
  not the text.
- `refused-invalid-request.json`: the request's `agent` is not a string.

Other bare templates (`kind: "template"`) report registration and approval, not
a running instance. Embedded bare templates with no registration row show
`error` / `unregistered`. For an unknown project package with no registration
row, core cannot know its kind yet and shows `instance`, `pending` /
`unregistered`. Bare templates cannot be switched off and an override returns
`flow_instance_unknown` when there is no per-agent instance row. A template
declared with an explicit `instance` binding reports `kind: "instance"` and
the status of that binding. Those bound instances do not support overrides
yet, so `off` is always false and `pinned_version` is null for them too.

## Regenerating

From the repository root:

```sh
PERSONA_FLOWS_VECTOR_OUTPUT="$PWD/test-vectors/persona-flows-v1" \
  cargo nextest run -p prefrontal-core-module --bins -E 'test(persona_flows_vectors)'
```

On a normal run (without the environment variable), the test
compares the real handler replies and the checksums byte for byte.
