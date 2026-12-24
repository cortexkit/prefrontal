# Fusiform served payloads, standby rate

`cases.json` holds the catalog replies that carry the money fact
`rate.standby.per_second` (`per` is a number of seconds). Each case value is
a byte-for-byte slice of
`crates/fusiform-module/fixtures/served-payloads.json` at fusiform commit
`813d6a59`. The full golden's SHA-256 is
`15386edd413c8e05845a53d4f873c09325390f983d41a032e69cbbdd2f99814f`.

Only these six cases carry the key, so the rest of the golden is not vendored:

- `catalog.get — GPT-Live-1.2 sourced standby rate`, the new page that serves
  the fact on `openai/gpt-live-1.2` (and names it in `fact_overrides`).
- the five `catalog.status` cases, which list the key in `served_facts`.

Prefrontal does not read `rate.standby.per_second`. `catalog.get` pages are
decoded by `get` in `crates/prefrontal-runners/src/fusiform_catalog.rs`, which
keeps `catalog_version`, `resolved_at_ms`, and each model row. `catalog.status`
goes through the shared envelope check and the `catalog_version` read. The
compat test checks that every vendored case decodes to the same result as that
case with the key removed from the model row and from `served_facts`.
