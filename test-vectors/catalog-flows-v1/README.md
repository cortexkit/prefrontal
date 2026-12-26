# Catalog flow replies

`ensure-*.json` records the real `flow.instance.ensure` handler. The test
delivers card decisions before recording the `declined` and `ensured` replies.
`ensure-refused-vault.json` follows an answered statement refusal from a
simulated vault: a newer ensure creates no card and makes no new vault request.
The test seeds a bound secret in the catalog store to reach the vault path;
today's catalog intake would refuse that declaration. Published manifests
cannot name vault entries, and provider secrets still need a reference to the
vault connection chosen during install review.

`first-use-card-request.json` records the outbound `consent.request` from the
catalog copy filer. The ordinary `flow_install` card names the copy as its
subject and preserves the installed catalog manifest and code hash.

`flow-copy-changed-*.json` records the inline `flow_copy_changed.v1` bus
payloads from a single copy. The test reserves a first-use card, declines it,
reserves a second card, approves it, then applies an install generation that
drops the package. The `ensured` sample is the fourth change, because reserving the
second card produces another `pending` event before it. Replaying a
generation or retrying a card send does not create another event.

`ensure-catalog-install.json` records a board-tidy package ensured for the
fixture Alfonso: its manifest keeps its own board and a digest grant addressed
to `$self` (the Alfonso the copy runs as), so the copy stays within the
install-approval bound and the reply carries
`approval.kind == "catalog_install"` with no card.
`flow-copy-changed-catalog-install.json` carries the `ensured` event it
publishes. `ensure-catalog-install-replaced-pending.json` records the same
shape after a pending card: the copy is re-ensured at a newer generation, the
old card is superseded, and
`flow-copy-changed-catalog-install-replaced-pending.json` carries the `ensured`
event. `ensure-out-of-bound-pending.json` records the same package with one
network fetch host added to the manifest, which pushes the copy outside the
install-approval bound: it stays on the card path and replies `pending` with a
`card_id`. The `catalog_install_approval_records_real_handler_replies` test
regenerates these exchanges, event payloads, and checksums and compares them
with these files.

`check-reply.json` is checksum-only for the current renderer; its card section
does not include the structured built-in grant rows.
The other samples in this directory retain their existing handler comparisons.
