# Consent package-card v1 request vector

`request.json` is one `consent.request` as core sent it for the approval of a flow package: the compact JSON envelope with `method`, `params` and the persisted request `binding`. It was recorded, not written by hand. The recording leaves out the optional `warnings`, `comparison` and `capabilities` members, so it isn't a complete card.

It is frozen. The code that built these cards has moved out of this repository, so no test here writes or reads the file. `flow-card-explanations-v1` holds full requests and `flow-card-structure-v1` covers more structured content.

## Package field meanings and JSON types

The serialized package is a JSON object with these fields:

- `package`: JSON string, the registered package id.
- `version`: JSON integer, the registered package version.
- `code_hash`: JSON string, lowercase 64-character hexadecimal **BLAKE3**, not SHA-256. It hashes the framed exact script and manifest byte strings.
- `script`: JSON string containing the exact registered script text.
- `manifest_json`: JSON string containing the manifest's JSON text, not a nested JSON object.

## Maximum source size

Basal's `package.register` accepts a script up to 1 MiB (1,048,576 bytes) and manifest text up to 64 KiB (65,536 bytes), inclusive, under separate limits. The largest combined `script` plus `manifest_json` text is therefore 1,114,112 bytes.

## Phone-facing projection

The phone-facing record copies request fields such as `prompt`, `options` and `facts` with camelCase names. The card payload is `package` for this request and `flowInstall` for flow-install cards.

The two cards are **not identical**. A package card says `Package` where a flow card says `Flow`, shows `$self` grants as “this agent”, and adds a `Runs as` fact. This package request supplies the options `allow` and `deny`. The provider used for this sample does not advertise explanations, so the request has no `explanation`.

## Checksum

SHA-256 of the exact `request.json` bytes: `e22e80f40e93e3228c5ceae6c44cfb377588aa6559568230692d311e16368ec4`.

`SHA256SUMS` contains the same checksum in the standard `sha256sum` format.
