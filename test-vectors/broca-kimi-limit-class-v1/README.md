# Captured Kimi permission-wall reply samples

These are untouched terminal RPC reply bodies from the real `ck-broca` serializers, not
reconstructed JSON, normalized goldens, or production-log excerpts. `SHA256SUMS` covers
all twelve replies and `PROVENANCE.json`.

`before` and `after` come from two builds of Broca that differ only in how they classify
this limit. `PROVENANCE.json` names both commits.

Each build ran three sessions: the 5-hour message and both billing-cycle URL variants.
No live credentials or stores were used.

A real-daemon fixture returned Kimi `permission_error` HTTP 403 bodies on the Anthropic
Messages wire family. The fixture
uses its synthetic `anthropic` provider/model and `apikey:anthropic:work` credential;
it does **not** claim those are production Kimi identities. Both builds received the
same captured body per scenario. The fixture waited for the real run to finish, then
captured complete `run.status` and `run.result` RESPONSE bodies directly through
`route_request_terminal`, before parsing. The JSON envelopes, member order and bytes
were written unchanged.

## Observed byte/field changes

For every one of the six paired replies, the only changed JSON paths are:

- `result.error.class`: `permanent` → `transient`.
- `result.error.provider_code`: `permission_error` → `account_limit_exhausted`.
- `result.error.credential_id`: absent → the synthetic `apikey:anthropic:work`.

The credential field is the existing error enrichment for a credential-scoped account
limit; its addition is not a new serializer field or a newly exposed secret. All other
JSON fields, including the original provider diagnostic message, are equal. Neither
reset timestamp nor reset source is invented. No member was removed or rewritten in
these raw artifacts to make the pairs match.

The new class is intentional: a Kimi usage limit used to end as a permanent permission
error; it is now a transient account limit.
