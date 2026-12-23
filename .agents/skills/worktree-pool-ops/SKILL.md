---
name: Worktree pool operations
description: Pre-warm clean worktree slots, adopt them with version fences, and quarantine anything that fails its guard.
keywords: worktree, pool, prewarm, adoption, slot, hydration, clean, quarantine, version, janitor
---
# How do I operate the worktree pool?

Enable the worktree pool only when repeated delegated work justifies pre-warming. `worktrees.pool.size` is the only setting: above 0 it turns the pool on. A ready slot is used for at most 24 hours, and nothing is pre-warmed while the host's one-minute load is above 8; both limits are fixed. Keep the pool root separate from the repository's source tree and let Alfonso own its lifecycle.

## Slot lifecycle

A slot moves through `reserved`, `filling`, `ready`, `acquiring`, `consumed`, and teardown states. `quarantined` states mean a guard found a safety problem; do not reuse or manually patch a quarantined slot.

- Pre-warming creates a detached worktree from the selected base and hydrates only the configured copy set.
- A ready slot carries its base SHA, worktree version, and hydration result. A worker can adopt it only if those values still match its acquisition intent.
- Adoption is compare-and-set. If a worker or janitor changed the row first, abandon the stale intent and acquire a fresh slot.
- A slot that exceeds maximum age, fails a cleanliness check, or cannot prove its base is quarantined and torn down.

## Troubleshooting

A launch that names no base cuts the worker's worktree from the parent's HEAD, so uncommitted parent files never reach the worker; the launch reply lists them under "Not in the worker's base (uncommitted)". Commit anything the worker needs before launching, or cancel after reading that line. Prefer copy-on-write hydration for large repositories, use explicit `copy` paths for files that must be present, and exclude secrets and generated caches. After a worker finishes, finalize it through the background-task lifecycle so the branch remains the durable source of truth and the directory can be reclaimed safely.
