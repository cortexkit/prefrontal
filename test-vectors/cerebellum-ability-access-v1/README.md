# Ability access v1

The desktop and phone raise their call timeouts to **at least 300 seconds**
for `ability_access.choices` and `ability_access.grant`. Choices may wait for
source setup and complete listings. A grant may wait up to 290 seconds for the
operator's computer check.

## Management calls

In `management/`, the `.request.json` and `.reply.json` files contain exact
frame bodies, without the frame header. The final newline is not sent on the
wire. `SHA256SUMS` hashes the complete files, including their final newline.

| Request | Successful replies |
| --- | --- |
| `choices` | `choices.ungranted` has no `picks`; `choices.granted` returns the saved pick. `choices.calendar-disappeared` has `picks: {}` because the only picked calendar is gone, even though another calendar still lists. |
| `grant` | `grant` confirms the choice and returns `granted`. Submit the `reach_digest` and option ID from `choices` without modifying them. |
| `get` | `get.none` before grant and after revoke; `get.granted` after grant. |
| `list` | `list.granted` shows a durable calendar grant; `list.none` shows the same abilities without any covering grant. `list.unavailable` shows four catalog-installed rows that cannot be used, one per `unavailable` code (`ability_changed`, `ability_version_revoked`, `platform_unlisted`, `reach_unenforceable`); `list.unavailable-host` shows a catalog-installed row with `ability_host_unavailable`. Both reuse the `list` request. The revoked row keeps its covering grant, so a row can read `granted` and `unavailable` at once. |
| `revoke` | `revoke` returns `none`. |
| `guides` | `guides` returns one row per ability turned on for the agent, sorted by ability name. A built-in row carries `guide: {text}`; an installed row carries `guide: {path, sha256}`, naming the guide file in its catalog archive. |

Each `list` row also carries `operations`, the exact `action` strings
`ability_use` takes, and `namespace`, the short name codemode calls the
ability by (`tools.<namespace>.<operation>`, with each `.` in the action
written as `_`). An installed package published without a namespace has no
`namespace` member. Cerebellum lists every declared namespace as is, clashes
included; codemode settles clashes when a program starts.

Automations may call `list` from a flow route, for the agent its daemon scope
stamp names. `list.automation` is that reply for an Alfonso with the built-in
Calendar and the installed `@acme/ability-planner` turned on. The planner
declares `calendar`, the same as the built-in, and `@acme/ability-browser-notes`
declares `browser_use`, the name of a tool. `list.foreign-agent` shows a run
asking for another agent: it gets `operator_authority_required`, which
Automations treats as no abilities. A run may call no other `ability_access`
method. The `guides` sample comes from the same Alfonso. These samples are
recorded with the built-in rows for Linux and the host review key set, so the
installed rows are not marked `ability_host_unavailable`.

Each `list` row and successful `choices` reply includes the ability's manifest
`title`, exactly as it appears in `target.label` on the confirmation card shown
when turning on the ability. Both also include the package `version` and an
`acts` boolean that is true if any operation can act. `list` reports package
and grant information without reading personal stores or checking setup.
`unavailable` appears only on catalog-installed ability rows; built-in rows
never carry it. `list.unavailable` is recorded on Linux with the host review
key set (`reach_unenforceable` only occurs on Linux, and `ability_host_unavailable`
would mask the other codes when the key is unset); `list.unavailable-host` is
recorded with the key unset.
`get` still returns only `state` in its result.

Each section in a successful `choices` reply includes `item_noun`, a lowercase
singular noun with no article. Use it to name a list that still needs a choice,
for example, “Choose at least one calendar first.” The Cingulate card's
`card_picks` sections carry the same `item_noun` from the same table, so the
greyed Allow reads “Choose at least one calendar first.” The noun is display
only and is not part of `picks_digest`.

The parameter and pick refusals have request and reply files with the same
stem. `missing_ability` gives `ability_unknown` when there was no grant and
`ability_not_installed` when removal clears a saved grant. `retired_method`
gives an `unknown_method` error frame. The other refusal replies reuse the
normal request: `get` with an unauthorized caller, `list` with an unusable
grants store, or `choices` with source or setup problems. All confirmation
refusals use the normal `grant` request. In particular, `cancelled.reply.json`
records a confirmation withdrawn while `grant` is still live;
`request_cancelled.reply.json` records cancellation of `grant` itself.

`ability-turn-on.json` is the Cingulate card request, not a management call.
`ability_access_changed.json` shows the grant and revoke event notices, with
their message IDs masked.
