# broca 0.4.112 `role.describe` reply

`role-describe-reply.json` is the reply body broca 0.4.112 served to `role.describe` on
23 Nov 2026 (`broca-session raw --op role.describe`, a synthetic bind identity), cut out of the
CLI's `{"result": ...}` wrapper byte for byte. 0.4.112 declares `call_yield` and `cache_policy`
and not `notice_yield`, so a plan for it carries no sender `yields` mark.
