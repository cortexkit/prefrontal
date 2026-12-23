# Gather wait-status route requests v1

Producer: a caller that waits for background work. It sends
`gather.wait_status` with `requestId`, `id`, and `callerSession`. Each file is
the complete route `method`/`params` envelope consumed by core, for the visible,
running, not-found, forbidden-session, and missing-session cases. The route handler replaces caller
identity from its bound route, as it does for live requests.
