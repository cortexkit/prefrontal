# Hosted push submit vectors

Every file is copied byte-for-byte from Callosum tag `push-submit-vectors-v2.1`,
commit `3ec5084b`, under `test-vectors/push-submit/`. That tag adds
`sealed-versions.json` (sealed-payload envelope version 2) and changes one case
in `refusals.json`: the one-byte `Ag==` payload, a version 2 frame, now reads
`is too short for version 2`. The other files are unchanged since
`push-submit-vectors-v2.0`. The local directory name is retained so existing
request-vector pins stay put.

SHA-256:

- requests.json: `19240911a6727b99c253e612aba24e516d035db161cc2b976ece1a8f8d61f9d9`
- refusals.json: `c2b0b09a590a7547224caa14db7b0b745ef24f6462c7d49befe574e3d18a6b13`
- responses.json: `522535c4e16a80d6b332fc7ae851fea26b255c9ce918a3587e9121743266b759`
- worker-replies.json: `8370693b9520ff80cab48d2e469457f5bc352ac2eae414b9fb41ec497789a891`
- accepted.json: `c0944887a1563351a503cf33bb56765e7597d512f46c736be83cf597a07f5658`
- sealed-versions.json: `13fe0394a1ca2166785c8b884a0cb38de3a4bf2ae9a04e7c96de9dff3e25433d`

`sealed-versions.json` names each envelope version's size boundaries: version 1
accepted at its 2097-byte cap and refused at 2098; version 2 (version byte,
8-byte sender key id, encapsulated key, ciphertext) accepted at its 2105-byte
cap and refused at 2106, accepted at its 10-byte minimum and refused at 9; and
version 3 refused. Core's request validator gives the same answer and the same
words for each.

The requests are the production **worker** builders' output: their destination
field is `x25519_pubkey_hex`. The local management operation uses
`target_x25519_pubkey_hex`; core's tests assert that one spelling change and the
`callosum.push_submit` envelope, then compare all worker fields exactly. Sealed
plaintext kinds retain the phone's existing v1 vocabulary (`ask_resolved`), while
the hosted transport maps that kind to `resolved`.

`worker-replies.json` pins all 15 real hosted route replies, including each
body's exact byte order. Core decodes the HTTP 200 bodies directly. For the two
non-200 replies (400 and 401), Callosum supplies the `rendezvous_refused` outcome
from `responses.json` instead of forwarding the raw body. That file contains
only Callosum-produced outcomes: other non-200 statuses and oversized HTTP 200
bodies are `rendezvous_indeterminate`, not proof of refusal or delivery. Retry
follows the explicit `retryable` field, including for future unknown error codes;
the APNs collapse id deduplicates retries after a possibly accepted push.
