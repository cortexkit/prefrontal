# Prepare before creating a Fonso

Design examples, not handler captures. IDs and expiry are illustrative. The install reply follows the existing Pi example. No changes to list paging, the view or the final install reply.

On the same unbound prefrontal management route as install, call prepare after obtaining the tag floor and before creating the Fonso. Persist the opaque prepare_id and expires_at_ms (UTC epoch milliseconds, one hour from successful preparation). Pass the same import_id, source and tag_floor at install. Use different keys for prepare and install. On timeout, transport failure or busy, retry the same operation with the same key. On unsupported, stop before creation. On explicit retry or prepare_gone use fresh keys for both operations; never create a second Fonso or fall back to a legacy install. A mismatch is a caller error.

Discard an unused preparation by id on stop or cancellation. Discard is idempotent and cannot undo a started install. A missing prepare_id field on install means the legacy flow, only for older in-flight rows. A supplied id must never silently select that flow.
