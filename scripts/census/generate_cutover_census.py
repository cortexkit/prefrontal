#!/usr/bin/env python3
"""Build a directory-to-project cutover inventory from a fresh scan.

Every closed-rule lexical hit in the declared scan roots is catalogued. Known
identity sites receive conversion metadata; other hits are retained-path
inventory. The writing_slice field records the migration stage that owns the
file's path, or null for files outside those ownership boundaries.

The gate builds this inventory in memory. This CLI emits an optional diagnostic
artifact, not a checked-in source of classifications.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parent.parent.parent


# (file_suffix_or_exact, symbol) -> override metadata
# More specific identity sites get implementation-bearing classification.
IDENTITY_OVERRIDES: dict[tuple[str, str], dict] = {}


def _add_override(file_substr: str, symbol: str, **meta: object) -> None:
    IDENTITY_OVERRIDES[(file_substr, symbol)] = meta


# --- Seven SQL roles + worktree + bindings (minimum coverage) ---
_add_override(
    "crates/prefrontal-core-store/",
    "directory",
    lifetime="durable_sql_role",
    persistence_boundary="sql_column",
    create_update_classification="create_only_stamp",
    provisional_owner="role",
    revalidation="eligible",
    restart_behavior="survives_restart",
    retained_path_use="migration_input",
    nullability="legacy_nullable_reviewed",
    marker_kind="project_id_provisional_mint",
    writing_slice="slice-4-durable-identity-and-coordinator",
    test_id="cutover-sql-role-directory",
    sql_classification="identity_column",
)
_add_override(
    "crates/prefrontal-core-store/",
    "added_by_directory",
    lifetime="durable_sql_role",
    persistence_boundary="sql_column",
    create_update_classification="create_only_copy",
    provisional_owner="role",
    revalidation="eligible",
    restart_behavior="survives_restart",
    retained_path_use="migration_input",
    nullability="owner_scope_all_null_or_all_populated",
    marker_kind="none",
    writing_slice="slice-4-durable-identity-and-coordinator",
    test_id="cutover-sql-role-peer-owner",
    sql_classification="identity_column",
)
_add_override(
    "crates/prefrontal-core-store/",
    "to_directory",
    lifetime="durable_sql_role",
    persistence_boundary="sql_column",
    create_update_classification="create_only_copy",
    provisional_owner="role",
    revalidation="eligible",
    restart_behavior="survives_restart",
    retained_path_use="migration_input",
    nullability="project_id_non_null_origin_non_null",
    marker_kind="none",
    writing_slice="slice-4-durable-identity-and-coordinator",
    test_id="cutover-sql-role-peer-message-recipient",
    sql_classification="identity_column",
)
_add_override(
    "crates/prefrontal-core-store/",
    "parent_directory",
    lifetime="durable_sql_role",
    persistence_boundary="sql_column",
    create_update_classification="create_only_stamp",
    provisional_owner="role",
    revalidation="eligible",
    restart_behavior="survives_restart",
    retained_path_use="migration_input",
    nullability="legacy_nullable_reviewed",
    marker_kind="project_id_provisional_mint",
    writing_slice="slice-4-durable-identity-and-coordinator",
    test_id="cutover-sql-role-manager-task-parent",
    sql_classification="identity_column",
)
_add_override(
    "crates/prefrontal-core-store/",
    "caller_directory",
    lifetime="durable_sql_role",
    persistence_boundary="sql_column",
    create_update_classification="create_only_stamp",
    provisional_owner="role",
    revalidation="eligible",
    restart_behavior="survives_restart",
    retained_path_use="migration_input",
    nullability="project_id_non_null_origin_non_null",
    marker_kind="project_id_provisional_mint",
    writing_slice="slice-4-durable-identity-and-coordinator",
    test_id="cutover-sql-role-consult-caller",
    sql_classification="identity_column",
)

# Event-project selection removal
for sym in (
    "route_subscription_project",
    "route_event_project",
    "known_project_roots",
):
    _add_override(
        "crates/prefrontal-core-module/src/events_consumer.rs",
        sym,
        lifetime="removed_site",
        persistence_boundary="in_memory_only",
        create_update_classification="remove",
        provisional_owner="none",
        revalidation="n_a",
        restart_behavior="n_a",
        retained_path_use=None,
        nullability="not_applicable",
        marker_kind="none",
        writing_slice="slice-6-bind-routing-and-barrier",
        test_id=f"cutover-remove-{sym.replace('_', '-')}",
        old_path_symbol=sym,
        replacement_id_symbol=None,
    )

_add_override(
    "src/features/alfonso-core/",
    "routeProjectRoot",
    lifetime="runtime_binding",
    persistence_boundary="wire_payload",
    create_update_classification="create_only_stamp",
    provisional_owner="binding",
    revalidation="eligible",
    restart_behavior="connection_local",
    retained_path_use="creation_boundary_stamping_input",
    nullability="project_id_non_null_origin_non_null",
    marker_kind="project_id_provisional_mint",
    writing_slice="slice-6-bind-routing-and-barrier",
    test_id="cutover-plugin-route-project-root",
)
_add_override(
    "src/features/alfonso-core/",
    "projectRoot",
    lifetime="runtime_binding",
    persistence_boundary="wire_payload",
    create_update_classification="retained_path_only",
    provisional_owner="none",
    revalidation="n_a",
    restart_behavior="connection_local",
    retained_path_use="opaque_transport_pool_key",
    nullability="not_applicable",
    marker_kind="none",
    writing_slice="slice-6-bind-routing-and-barrier",
    test_id="cutover-plugin-project-root-pool-key",
)

# Worktree
_add_override(
    "crates/prefrontal-ground/src/worktree.rs",
    "repo_root",
    lifetime="embedded_worktree",
    persistence_boundary="json_blob_field",
    create_update_classification="create_only_stamp",
    provisional_owner="role",
    revalidation="eligible",
    restart_behavior="survives_restart",
    retained_path_use="worktree_record_key",
    nullability="project_id_non_null_origin_non_null",
    marker_kind="project_id_provisional_mint",
    writing_slice="slice-4-durable-identity-and-coordinator",
    test_id="cutover-worktree-repo-root",
)


def pick_override(file: str, symbol: str, rules: Any) -> dict | None:
    # Prefer longest file_substr match. Skip overrides whose writing_slice
    # fence does not contain the file (e.g. store SQL-role overrides must not
    # claim migration files owned by slice 3).
    best: tuple[int, dict] | None = None
    for (substr, sym), meta in IDENTITY_OVERRIDES.items():
        if sym != symbol or substr not in file:
            continue
        ws = meta.get("writing_slice")
        if ws is not None:
            owners = rules.slices_for_file(file)
            if ws not in owners:
                # Allow override metadata without the slice when the file is in
                # another cutover fence; caller will assign the fence owner.
                meta = {k: v for k, v in meta.items() if k != "writing_slice"}
        score = len(substr)
        if best is None or score > best[0]:
            best = (score, meta)
    return dict(best[1]) if best else None


def owner_for(file: str) -> str:
    if file.startswith("crates/prefrontal-core-store/"):
        return "prefrontal-core-store"
    if file.startswith("crates/prefrontal-core-module/"):
        return "prefrontal-core-module"
    if file.startswith("crates/prefrontal-runtime-tests/"):
        return "prefrontal-runtime-tests"
    if file.startswith("crates/prefrontal-ground/"):
        return "prefrontal-ground"
    if file.startswith("crates/prefrontal-runners/"):
        return "prefrontal-runners"
    if file.startswith("crates/prefrontal-base/"):
        return "prefrontal-base"
    if file.startswith("crates/prefrontal-campaign/"):
        return "prefrontal-campaign"
    if file.startswith("crates/prefrontal-core/"):
        return "prefrontal-core"
    if file.startswith(("packages/opencode/src/", "packages/core/src/", "packages/pi/src/")):
        return "plugin-typescript"
    if file.startswith("scripts/"):
        return "scripts"
    return "repository"


def writing_slice_for(file: str, override: dict | None, rules: Any) -> str | None:
    if override and "writing_slice" in override:
        return override["writing_slice"]  # type: ignore[return-value]
    owners = rules.slices_for_file(file)
    if len(owners) == 1:
        return owners[0]
    return None


def stable_id_for(file: str, symbol: str) -> str:
    digest = hashlib.sha1(f"{file}::{symbol}".encode()).hexdigest()[:12]
    safe_sym = re.sub(r"[^a-zA-Z0-9]+", "-", symbol).strip("-").lower()[:40]
    safe_file = re.sub(r"[^a-zA-Z0-9]+", "-", Path(file).name).strip("-").lower()[:24]
    return f"hit-{safe_file}-{safe_sym}-{digest}"


def default_entry(file: str, symbol: str, kind: str, rules: Any) -> dict:
    override = pick_override(file, symbol, rules)
    ws = writing_slice_for(file, override, rules)

    if file.endswith(".sql"):
        try:
            text = (rules.ROOT / file).read_text(encoding="utf-8", errors="replace")
        except OSError:
            text = ""
        sql_class = rules.classify_sql_symbol(symbol, text, file)
        base = {
            "lifetime": "migration_sql",
            "persistence_boundary": "sql_column",
            "create_update_classification": "migration_backfill"
            if sql_class.startswith("identity")
            else "retained_path_only",
            "provisional_owner": "none",
            "revalidation": "n_a",
            "restart_behavior": "n_a",
            "retained_path_use": "migration_input"
            if sql_class.startswith("identity")
            else "filesystem_layout",
            "nullability": "legacy_nullable_reviewed"
            if sql_class.startswith("identity")
            else "not_applicable",
            "marker_kind": "none",
            "test_id": "cutover-sql-migration-inventory",
            "writing_slice": "slice-3-migration-schema"
            if file.startswith("crates/prefrontal-core-store/migrations/")
            else ws,
            "sql_classification": sql_class,
        }
    else:
        base = {
            "lifetime": "inventory_only",
            "persistence_boundary": "in_memory_only",
            "create_update_classification": "retained_path_only",
            "provisional_owner": None,
            "revalidation": "n_a",
            "restart_behavior": "n_a",
            "retained_path_use": "filesystem_layout",
            "nullability": "not_applicable",
            "marker_kind": None,
            "test_id": None,
            "writing_slice": ws,
            "sql_classification": None,
        }
        # If the file sits in a cutover fence, keep writing_slice so later slices
        # own conversion; still retained-path until classified as identity.
        if ws is None:
            base["writing_slice"] = None

    if override:
        base.update(override)
    # Store identity rules also describe Rust call sites. SQL syntax metadata
    # belongs only to migration files, even when the identity role is shared.
    if not file.endswith(".sql"):
        base["sql_classification"] = None

    # Reconcile writing_slice with the file's resolved fence after overrides.
    owners = rules.slices_for_file(file)
    if base.get("writing_slice") is not None and base["writing_slice"] not in owners:
        base["writing_slice"] = owners[0] if len(owners) == 1 else None
    elif base.get("writing_slice") is None and len(owners) == 1:
        # Keep inventory classification but record the owning slice when the
        # path is fenced, so census-to-slice validation stays coherent.
        if base.get("create_update_classification") != "retained_path_only":
            base["writing_slice"] = owners[0]
        elif file.startswith("crates/prefrontal-core-store/migrations/"):
            base["writing_slice"] = "slice-3-migration-schema"
        elif owners:
            base["writing_slice"] = owners[0]

    # Implementation-bearing entries need a test_id.
    if base.get("writing_slice") and base.get("test_id") is None:
        if base.get("create_update_classification") not in {"retained_path_only", "n_a"}:
            base["test_id"] = f"cutover-pending-{stable_id_for(file, symbol)}"
        else:
            base["test_id"] = f"cutover-inventory-{stable_id_for(file, symbol)}"

    # Non-implementation inventory outside fences.
    if base.get("writing_slice") is None:
        base["lifetime"] = base.get("lifetime") or "inventory_only"
        if base.get("create_update_classification") not in {
            "retained_path_only",
            "migration_backfill",
            "n_a",
            "remove",
        }:
            base["create_update_classification"] = "retained_path_only"

    cuc = base["create_update_classification"]
    old_path = base.pop("old_path_symbol", None)
    repl = base.pop("replacement_id_symbol", None)
    if old_path is None and cuc in {
        "create_only_stamp",
        "create_only_copy",
        "remove",
        "read_predicate",
        "mutation_predicate",
    }:
        old_path = symbol
    if repl is None and cuc in {
        "create_only_stamp",
        "create_only_copy",
        "read_predicate",
        "mutation_predicate",
    }:
        repl = "project_id"

    entry = {
        "stable_id": stable_id_for(file, symbol),
        "owner": owner_for(file),
        "file": file,
        "symbol": symbol,
        "old_path_symbol": old_path,
        "replacement_id_symbol": repl,
        "lifetime": base["lifetime"],
        "persistence_boundary": base["persistence_boundary"],
        "create_update_classification": cuc,
        "provisional_owner": base["provisional_owner"],
        "revalidation": base["revalidation"],
        "restart_behavior": base["restart_behavior"],
        "retained_path_use": base["retained_path_use"],
        "nullability": base["nullability"],
        "marker_kind": base["marker_kind"],
        "test_id": base["test_id"],
        "writing_slice": base["writing_slice"],
        "retirement_group": None,
        "compatibility_kind": None,
        "lifecycle_source_id": None,
        "legacy_scope_source": None,
        "caller_module_id": None,
        "call_chain_source_ids": [],
        "sql_classification": base["sql_classification"],
    }
    return entry


def build_census(hits: Iterable[Any], rules: Any) -> dict[str, Any]:
    """Apply the committed classification rules to the current lexical hits."""
    pairs: dict[tuple[str, str], str] = {}
    for h in hits:
        pairs[(h.file, h.symbol)] = h.kind

    # Ensure named reintroduction tokens are catalogued even if absent today.
    named_sites = [
        (
            "crates/prefrontal-core-module/src/events_consumer.rs",
            "route_subscription_project",
            "rust",
        ),
        (
            "crates/prefrontal-core-module/src/events_consumer.rs",
            "route_event_project",
            "rust",
        ),
        (
            "crates/prefrontal-core-module/src/events_consumer.rs",
            "known_project_roots",
            "rust",
        ),
    ]
    for f, s, k in named_sites:
        pairs.setdefault((f, s), k)

    entries = [default_entry(f, s, k, rules) for (f, s), k in sorted(pairs.items())]

    # Force unique stable_ids (hash should already be unique).
    seen: set[str] = set()
    for e in entries:
        if e["stable_id"] in seen:
            e["stable_id"] = e["stable_id"] + "-x"
        seen.add(e["stable_id"])

    return {"schema": "directory-to-project-census-v1", "entries": entries}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="write a diagnostic artifact instead of stdout")
    args = parser.parse_args(argv)

    # Load the scanner without requiring a package install or a circular import.
    sys.path.insert(0, str(ROOT / "scripts"))
    spec = importlib.util.spec_from_file_location("census_drift", ROOT / "scripts/census-drift.py")
    assert spec and spec.loader
    rules = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = rules
    spec.loader.exec_module(rules)
    try:
        doc = build_census(rules.scan_repository(), rules)
    except rules.PhaseError as exc:
        print(f"census-drift: FAILED phase={exc.phase}: {exc.message}", file=sys.stderr)
        return 1
    output = json.dumps(doc, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output, encoding="utf-8")
        print(f"wrote {args.output} entries={len(doc['entries'])}")
    else:
        print(output, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
