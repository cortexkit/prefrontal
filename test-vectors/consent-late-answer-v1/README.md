# Late-answer notice, v1

Target bytes for the `consent_answered` purpose of core's `session.notice`,
specified in the [late-answer contract excerpt](CONTRACT-EXCERPT.md).
They were written to pin the wire before either side was built. Cingulate's
implementation must serialize exactly these bytes for the same inputs, and core
must decode them. Each file is compact JSON with no trailing newline. Its keys
appear in the order the files themselves use, the same as the example in the
contract, and the implementation must emit that order.

- `notice-answered.json`: a detached card answered by the operator.
- `notice-expired.json`: a detached card that expired. No `choice_id` or `choice_label`.
- `notice-withdrawn.json`: a detached card withdrawn by its requester. No `choice_id` or `choice_label`.

Check the files with `shasum -a 256 -c SHA256SUMS` from this directory.

## Complete route requests

`request.notice-*.json` pin the complete `{"method":"session.notice","params":...}` bodies formed from the exact `consent_answered` params above and Cingulate's documented ManagementSurface method envelope. The `params` fields follow the exact `consent_answered` fixture values above, with the symbolic fixture scope `sc_head_alf` normalized to the stable 32-character test scope `333…333` required by the core store. The complete method envelope follows Cingulate's documented ManagementSurface caller shape. The route-vector test seeds the matching scope before replay.
