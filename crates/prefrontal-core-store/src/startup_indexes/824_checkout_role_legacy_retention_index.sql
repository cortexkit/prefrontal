-- Build after startup. New role publications use project scopes, so this
-- checkout-only index empties as the old legacy revisions are reclaimed.
CREATE INDEX IF NOT EXISTS role_good_revision_legacy_checkout_retention_idx
ON role_good_revision_legacy(publication_order)
WHERE resolution_scope GLOB '(base, *, project:*/cortexkit/alfonso/worktrees/*)';
