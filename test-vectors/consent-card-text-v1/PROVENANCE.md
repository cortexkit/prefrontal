# Provenance

These files are byte-for-byte copies from the Cingulate repository's
`test-vectors/consent-card-text-v1/` corpus (tag `consent-card-text-v1.1`, which changed only the
samples' source language from typescript to javascript). Cingulate's own handler produced them; see the
README in that corpus for how they are generated.

Only the files core's tests read are copied. `SHA256SUMS` holds Cingulate's
lines for exactly those files, so `shasum -a 256 -c SHA256SUMS` in this
directory checks the copies against the source corpus.

| File | What core's tests check against it |
|---|---|
| `flow-install-request.json` | Core's flow install `consent.request` carries `source` and `dry_run_text` as these exact bytes when Basal supplies the same script and dry-run text. |
| `package-request.json` | Core's package `consent.request` carries `source` as these exact bytes for the same script. Core never sends `dry_run_text` on a package card, because packages have no Basal dry run. |
| `would-over-cap-request.json`, `would-over-cap-reply.json` | Core refuses the same over-cap `would` list before raising a card, so Cingulate never sees it. |
| `dry-run-text-on-consent-request.json`, `dry-run-text-on-consent-reply.json` | Core never sends a `consent` card at all, so it never sends `dry_run_text` on one. |

The request files are Cingulate's own request envelopes, not captures of
core's traffic: their other fields (facts, `flow_install` body, preview) are
Cingulate's samples. Core's tests compare only the `source` and
`dry_run_text` members, byte for byte.

To refresh, copy the six files listed in the table above from a newer tagged
Cingulate commit, update `SHA256SUMS` from that commit's corpus, and record the
commit here.
