# Provenance

These request and reply bytes were served by the Entorhinal catalog handler
using deterministic package, agent and clock inputs. Core decodes the served
bytes independently rather than generating its own expected replies. See the
[fixture description](README.md) for the test recipe and `SHA256SUMS` for the
exact pins.

The decoder test checks all eleven cases, including three chunks of the blob,
an empty read at EOF, refusal of an unknown digest, generation activation and
pin-status changes. The blob assembler verifies the digest of the joined bytes.

`install-provenance.json` is byte-for-byte from Entorhinal's
`test-vectors/catalog-generation-v1/install-provenance.json`. Its two generation
reads carry `installed_by` and, for the card-backed agent request, `card_id`.
The acknowledgement reply does not carry install provenance.
