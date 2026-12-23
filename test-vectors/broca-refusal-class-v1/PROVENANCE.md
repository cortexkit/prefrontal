# Provenance

Only the `core-plan-send/` bodies Core's tests read were copied: the final refusals
(`model_no_catalog_row` before and after, `variant_no_route_tier`, `variant_not_defined`)
and the retryable ones (`catalog_not_loaded`, `credentials_unavailable`).
`credentials_unavailable.after.json` is Broca's regenerated body, which refuses with
code `transient` and names `credentials_unavailable` only as `detail.cause`.

Broca's drain refusals were copied from the same folder later, once Broca published them:
`module_stopping.{before,after}` (a first send while Broca stops) and
`module_stopping_resend.{before,after}` (a keyed resend of an admitted send while Broca
stops). The `after` bodies refuse with `transient` and `detail.cause: "module_stopping"`;
the `before` bodies are the older bare `open_failed`.
