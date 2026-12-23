# Cingulate permission notices, v1

The five `notice-*.json` files are Cingulate 0.2.0 durable outbox examples.
Do not reformat them. The prefrontal-core-module tests pin each
file to the source SHA256, parse the actual bodies, and deliver them after
substituting core's registered scope refs for the source fixture labels
`worker` and `head`. The source epochs, purposes and display fields stay intact.

`CINGULATE_SHA256SUMS` is the source corpus's entire `SHA256SUMS`, copied without
changes. It also lists Cingulate's request/reply vectors, which are not imported
here. The prefrontal-core-module tests independently pin this manifest's hash and the five imported notice
hashes. A full `sha256sum -c` here would fail because the manifest also names
request/reply files absent from this smaller directory.

Cingulate sends `{"method":"session.notice","params":<notice>}` on core's
ManagementSurface. Its bind uses root `/`, harness `cingulate`, and session label
`permission-notices`; admission uses the daemon-attested reserved Cingulate
principal, not these caller-authored strings. The fixture tests exercise that
management route as well as the notice parser and lifecycle.


## Complete route requests

`request.notice-*.json` pin the complete `{"method":"session.notice","params":...}` route bodies. The `params` fields follow the matching Cingulate notice fixtures above, with their symbolic scope aliases normalized to the same stable 32-character scope refs used by `session_notice_tests::registered_source_notice` (`head` → `111…111`, `worker` → `222…222`). The method envelope follows Cingulate's ManagementSurface caller shape described at `test-vectors/tool-permission-notices-v1/README.md` and in the core route test. The route-vector test binds matching test scopes before replaying each request.
