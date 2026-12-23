-- Build after startup. New role publications use project scopes, so this
-- checkout-only index empties as the old pointers are reclaimed.
CREATE INDEX IF NOT EXISTS role_newest_good_checkout_retention_idx
ON role_newest_good(resolution_scope, role_id)
WHERE resolution_scope GLOB '(base, *, project:*/cortexkit/alfonso/worktrees/*)';
