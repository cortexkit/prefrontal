# Entorhinal project policy scenarios

The resolve and enumerate scenarios originated in Entorhinal 0.1.7.
They have been adapted to
`cortexkit-project-identity` 0.1.1's current handler sample shape: the process
`incarnation` and remote `owned` fields are populated, retaining the original
paths, checkout tokens and policy facts. These adapted files are synthetic
policy fixtures, **not byte-for-byte handler captures**. The `legacy-*` names
now describe replies that omit optional root-record fields, not replies missing
required fields. Consumer tests pin their SHA-256 hashes.

Unmodified real-handler captures live in `test-vectors/project-resolve-v1/`.
The shared crate's synthetic forward-extension samples live separately in
`test-vectors/project-identity-forward-compatibility/`.

Attachment fixtures (`attach-*.json`) are copied byte-for-byte from Entorhinal
0.1.9.
`attachment_producer_goldens_pin_request_success_and_refusals` pins their SHA-256
hashes and validates the request and success decoder, including idempotent repeats.
