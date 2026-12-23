# Mode-3 runner fixtures

- `mc-role-describe.json` is the captured, byte-for-byte JSON Canonicalization Scheme (JCS) response from Magic Context 0.49.26 at commit `39b258ab`, from `crates/mc-module/testdata/role-describe-compaction-provider.json`; it is captured, not hand-built. `SHA256SUMS` pins its 44,221 bytes (with no trailing newline).
- `mc-reminder-catalog.json` records the 77 advertised template ids and digests from that capture, sorted by id. `SHA256SUMS` pins the catalog bytes. Tests compare the full advertised catalog and every discovered `{id,text,slots}` object against it using the published runner crate's digest implementation, and explicitly check each template's slot kinds, including `part_tag`.
- The hashes preserve fixture provenance, not provider compatibility. Compatibility tests pin the capability names and full template contract, never `implementation_version`: a version-only change must leave the match intact. A separate synthetic stale-`tag` test preserves fail-closed coverage for the obsolete slot spelling.

The published conformance crate 0.7.0 contains live subject cases (`input_token_cap` and `ceiling`), not importable static state vectors. Core's state tests use the public 0.3.0 wire types those cases check, including the crate's `RunStatus::context_ceiling_wait` constructor. That constructor emits `active`; core also tests the agreed `paused` spelling.

The draft contract uses `delivery_order` as a send member in places; 0.3.0 uses array `delivery` and negotiates capability `delivery_order`. Its ceiling detail is `{window,size,cause}`, not `{window,est_tokens}`. Template sends omit `prompt` entirely. `origin` on session.send remains deferred; 0.3.0 does not require it.
