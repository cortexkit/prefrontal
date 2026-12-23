# Cingulate consent outcomes vectors

`consent-outcomes-refs-v1/` contains Cingulate 0.7.1 producer vectors,
retained byte for byte for interoperability testing.

The upstream `SHA256SUMS` SHA-256 is
`a9464870dee5e98bf66ea6802b2a5a139031799b42e0880e21f125122ef927d3`.
Prefrontal's contract test pins that manifest digest, every listed file's bytes, and
exact directory coverage. This note is outside the directory so it does not
change the upstream manifest's coverage.

The served replies use fixture subject `agent-alf`. Prefrontal's tests bind a local
registry agent to that fixture identity in test setup; the replies themselves
are not rewritten. Optional `late` and `single_use` flags are tested as served,
including `late_execution: "execute"` on a late card. `requester_label` is a
display field, not requester identity authority.
