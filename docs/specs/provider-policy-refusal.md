# Item-scoped provider policy refusals

Core recognizes explicit provider policy codes (`cyber_policy`, `bio_policy`, and `misalignment_policy_violation`), the `content_filter` code, and the normalized safety finish. It does not infer a policy refusal from an HTTP status, error class, or message text alone.

## Consumer behavior

- The execution ends with terminal reason `provider_policy_refusal`. Structured progress names the provider, code and refusal timestamp.
- A separate work-item-owned record retains the first refusal per provider, independently of task/session retention. Historical `provider code <code>; ...` failures from older core versions are recognized on reads and persisted on retry. Legacy `provider_refused` safety finishes remain readable.
- `work.get` supplies the item's exclusions to the launcher; `work(show)` renders `routing excludes openai: cyber_policy refusal on <UTC date>` even after later attempts.
- Provider ids use the existing `excludedRouteKeys` / `excludeRouteKeys` exclusion-spec path, which already excludes every model and variant for that provider. Core reselects before launch if an older launcher preselected an excluded provider, and refuses rather than falling back to it if selection fails.
- Typed policy failures do not charge a route strike or activate the legacy head-wide content-policy window. Unrelated items from the same head remain eligible for that provider.
- The failure wake, including delayed-wake refresh, recommends a plain `work(action="run", id=..., prompt=..., iq=...)` retry and explains that it will use a different provider. No automatic same-session nudge repeats the refused input.

## Regression controls

Core-module tests cover routing the retry to a different provider, displaying
the exclusion on `work(show)`, and including retry advice in the notice. The
safety-stop regression asserts that core does not retry on the same session.
