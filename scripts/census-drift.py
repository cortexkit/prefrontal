#!/usr/bin/env python3
"""directory-to-project cutover census-drift gate.

Scans the declared source roots and builds the current inventory in memory.
Validates its schema, ownership within migration-stage path boundaries,
reference integrity, and SQL classification. Only new SQL identity spellings
require a classification decision; ordinary path tokens are mechanical
inventory. Also checks scanner token fixtures and the accepted/refused request
shapes for identity-aware and legacy module connections.

Phases print the exact failing phase name on stderr when they fail.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, NoReturn

from census.generate_cutover_census import build_census

ROOT = Path(__file__).resolve().parent.parent
CENSUS_DIR = ROOT / "test-fixtures/census"
SCHEMA_PATH = CENSUS_DIR / "directory-to-project-census-v1.schema.json"
FIXTURES_DIR = CENSUS_DIR / "fixtures"
WIRE_TOLERANCE_DIR = FIXTURES_DIR / "wire-tolerance"
SCANNER_FIXTURES_DIR = FIXTURES_DIR / "scanner"

# Exact scan roots from the cutover specification.
SCAN_GLOBS = [
    "crates/prefrontal-core/src/**/*.rs",
    "crates/prefrontal-core-store/src/**/*.rs",
    "crates/prefrontal-core-store/migrations/**/*.sql",
    "crates/prefrontal-core-module/src/**/*.rs",
    "crates/prefrontal-runtime-tests/tests/**/*.rs",
    "crates/prefrontal-ground/src/**/*.rs",
    "crates/prefrontal-runners/src/**/*.rs",
    "crates/prefrontal-base/src/**/*.rs",
    "crates/prefrontal-campaign/src/**/*.rs",
    "scripts/rust-test-gate.sh",
]

# Generated outputs require a checked-in generator and an exact list. Empty
# until a generator is declared for this cutover.
GENERATED_EXACT: set[str] = set()
# The consumer module is intentionally gone; its historical SQL migrations
# remain scanned for identity policy, but the removed Rust source is not live.
RETIRED_SCAN_EXACT = frozenset({
    "crates/prefrontal-core-module/src/wake_external_events/consumers.rs",
})

SLICE_DEPS: dict[str, list[str]] = {
    "slice-1-census-and-gate": [],
    "slice-2-consumer-interfaces": ["slice-1-census-and-gate"],
    "slice-3-migration-schema": [
        "slice-1-census-and-gate",
        "slice-2-consumer-interfaces",
    ],
    "slice-4-durable-identity-and-coordinator": [
        "slice-1-census-and-gate",
        "slice-2-consumer-interfaces",
        "slice-3-migration-schema",
    ],
    "slice-5-leases-and-projections": [
        "slice-1-census-and-gate",
        "slice-3-migration-schema",
        "slice-4-durable-identity-and-coordinator",
    ],
    "slice-6-bind-routing-and-barrier": [
        "slice-1-census-and-gate",
        "slice-2-consumer-interfaces",
        "slice-3-migration-schema",
        "slice-4-durable-identity-and-coordinator",
        "slice-5-leases-and-projections",
    ],
    "slice-7-revalidation-scheduling": [
        "slice-2-consumer-interfaces",
        "slice-4-durable-identity-and-coordinator",
        "slice-6-bind-routing-and-barrier",
    ],
    "slice-8-compat-and-retirement": [
        "slice-1-census-and-gate",
        "slice-2-consumer-interfaces",
        "slice-3-migration-schema",
        "slice-4-durable-identity-and-coordinator",
        "slice-5-leases-and-projections",
        "slice-6-bind-routing-and-barrier",
        "slice-7-revalidation-scheduling",
    ],
}

# Fence patterns per slice. `d1-resolve-contract.json` is owned by slice 2 and is
# excluded from the slice-1 census fence even though it lives under the census
# directory.
SLICE_FENCES: dict[str, list[str]] = {
    "slice-1-census-and-gate": [
        "test-fixtures/census/**",
        "scripts/**",
    ],
    "slice-2-consumer-interfaces": [
        "crates/prefrontal-ground/src/projects_consumer.rs",
        "crates/prefrontal-ground/src/disk_truth.rs",
        "Cargo.toml",
        "Cargo.lock",
        "test-fixtures/census/d1-resolve-contract.json",
    ],
    "slice-3-migration-schema": [
        "crates/prefrontal-core-store/migrations/**",
    ],
    "slice-4-durable-identity-and-coordinator": [
        "crates/prefrontal-core-store/src/*.rs",
        "crates/prefrontal-ground/src/worktree.rs",
    ],
    "slice-5-leases-and-projections": [
        "crates/prefrontal-core-module/src/provider_leases.rs",
        "crates/prefrontal-core-module/src/manager_runtime.rs",
    ],
    "slice-6-bind-routing-and-barrier": [
        "crates/prefrontal-core-module/src/main.rs",
        "crates/prefrontal-base/src/hire_identity.rs",
        "crates/prefrontal-core-module/src/events_consumer.rs",
        "packages/*/src/features/alfonso-core/**",
    ],
    "slice-7-revalidation-scheduling": [
        "crates/prefrontal-ground/src/revalidation.rs",
        "crates/prefrontal-ground/src/markers.rs",
    ],
    "slice-8-compat-and-retirement": [
        "crates/prefrontal-core-module/src/dispatch.rs",
        "crates/prefrontal-base/src/hire_invite.rs",
        "packages/*/src/tools/**",
        "packages/*/src/features/host-bridge/**",
    ],
}

SLICE1_EXCLUSIONS = {
    "test-fixtures/census/d1-resolve-contract.json",
}

IDENT_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b")
SQL_IDENT_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b")

# Closed Rust / SQL token rules from the cutover specification.
RUST_EXACT = frozenset({"directory", "dir", "origin_dir", "origin_path", "root"})
RUST_SUFFIXES = ("_directory", "_dir", "_path", "_root")

# Named tokens the scanner fixtures must exercise (match and non-match).
NAMED_MATCH_TOKENS = frozenset(
    {
        "projectRootExists",
        "stableProjectRoot",
        "rootExisted",
        "routeProjectRoot",
        "canonical_root",
        "routeIdentityKey",
        "route_subscription_project",
        "route_event_project",
        "known_project_roots",
    }
)

# Tokens that acceptance requires the fixture files to mention even when the
# closed generic rules would not match the identifier spelling alone.
FIXTURE_REQUIRED_TOKENS = NAMED_MATCH_TOKENS | frozenset({"routeIdentityKey"})

# SQL identity-bearing column spellings used for classification.
SQL_IDENTITY_COLUMNS = frozenset(
    {
        "directory",
        "origin_dir",
        "origin_path",
        "parent_directory",
        "caller_directory",
        "to_directory",
        "added_by_directory",
        "repo_root",
        # Existing storage roles used for delivery, work ownership, and project
        # selection; these were previously missed in top-level migration files.
        "delivery_directory",
        "origin_directory",
        "owner_held_directory",
        "work_directory",
    }
)

# A new *_directory spelling can be storage identity or harmless retained path
# text. Keep reviewed exceptions by spelling, not file, so moving SQL is free.
SQL_RETAINED_PATH_COLUMNS: dict[str, str] = {
    "working_directory": "Diagnostic adoption_failed_identity_leg enum value, not a stored directory identity.",
}

RETAINED_PATH_PERMANENT = frozenset(
    {
        "display",
        "diagnostics",
        "migration_input",
        "opaque_wire_payload",
        "opaque_transport_pool_key",
        "filesystem_traversal",
        "filesystem_layout",
        "worktree_record_key",
        "creation_boundary_stamping_input",
    }
)

# These classifications still carry path-based identity work. Each must have
# either a writing_slice responsible for converting the path or a retained_path_use
# explaining why the path must remain.
IDENTITY_BEARING_CLASSIFICATIONS = frozenset(
    {
        "create_only_stamp",
        "create_only_copy",
        "update_preserves",
        "read_predicate",
        "mutation_predicate",
        "migration_backfill",
        "remove",
    }
)


@dataclass(frozen=True)
class Hit:
    file: str
    symbol: str
    line: int
    kind: str  # rust | typescript | sql | gate


class PhaseError(Exception):
    def __init__(self, phase: str, message: str) -> None:
        super().__init__(message)
        self.phase = phase
        self.message = message


def fail(phase: str, message: str) -> NoReturn:
    raise PhaseError(phase, message)


def tracked_scan_files() -> list[str]:
    out = subprocess.run(
        # Explicit glob mode makes **/ include files directly under src/ and
        # migrations/, not just nested files as Git's default pathspec does.
        ["git", "ls-files", *(f":(glob){pattern}" for pattern in SCAN_GLOBS)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    files = [line for line in out.stdout.splitlines() if line]
    return [
        f
        for f in files
        if f not in GENERATED_EXACT
        and not (f in RETIRED_SCAN_EXACT and not (ROOT / f).is_file())
    ]


def strip_line_comments(text: str, lang: str) -> str:
    if lang == "sql":
        text = re.sub(r"--.*?$", "", text, flags=re.M)
    if lang == "gate":
        # Shell phase scripts use # comments; do not treat comment prose as hits.
        text = re.sub(r"#.*?$", "", text, flags=re.M)
    text = re.sub(r"//.*?$", "", text, flags=re.M)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return text


def split_identifier_segments(name: str) -> list[str]:
    parts: list[str] = []
    for chunk in name.replace("-", "_").split("_"):
        if not chunk:
            continue
        segs = re.findall(r"[A-Z]?[a-z]+|[A-Z]+(?![a-z])|[0-9]+", chunk)
        parts.extend(segs or [chunk])
    return parts


def rust_token_matches(name: str) -> bool:
    if name in RUST_EXACT:
        return True
    for suffix in RUST_SUFFIXES:
        if name.endswith(suffix) and len(name) > len(suffix):
            return True
    return False


def typescript_token_matches(name: str) -> bool:
    """Closed TS rule: a camelCase/PascalCase segment equals directory|dir|path|root."""
    segments = [s.lower() for s in split_identifier_segments(name)]
    return any(seg in {"directory", "dir", "path", "root"} for seg in segments)


def token_matches(name: str, kind: str) -> bool:
    # Named tokens (removed event-routing APIs, explicit acceptance fixtures)
    # are always hits so reintroduction cannot slip past closed-rule matching.
    if name in NAMED_MATCH_TOKENS:
        return True
    if kind in {"rust", "sql", "gate"}:
        return rust_token_matches(name)
    if kind == "typescript":
        return typescript_token_matches(name)
    return False


def file_kind(path: str) -> str:
    if path.endswith((".ts", ".tsx")):
        return "typescript"
    if path.endswith(".sql"):
        return "sql"
    if path.endswith(".rs"):
        return "rust"
    if path.endswith(".sh"):
        return "gate"
    return "rust"


def scan_file(rel: str) -> list[Hit]:
    path = ROOT / rel
    if not path.is_file():
        fail("census-drift", f"unreadable scan file: {rel}")
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        fail("census-drift", f"unreadable scan file: {rel}: {exc}")

    kind = file_kind(rel)
    body = strip_line_comments(text, kind if kind in {"sql", "gate"} else "code")
    hits: list[Hit] = []
    for line_no, line in enumerate(body.splitlines(), start=1):
        for match in IDENT_RE.finditer(line):
            name = match.group(1)
            if token_matches(name, kind):
                hits.append(Hit(file=rel, symbol=name, line=line_no, kind=kind))
    return hits


def scan_repository() -> list[Hit]:
    hits: list[Hit] = []
    for rel in tracked_scan_files():
        hits.extend(scan_file(rel))
    return hits


def classify_sql_symbol(symbol: str, file_text: str, file: str = "<sql>") -> str:
    """Classify a SQL lexical hit for migration inventory."""
    sym = symbol.lower()
    if sym in SQL_RETAINED_PATH_COLUMNS:
        reason = SQL_RETAINED_PATH_COLUMNS[sym]
        if not reason.strip() or len(reason.splitlines()) != 1 or sym in SQL_IDENTITY_COLUMNS:
            fail(
                "census-drift",
                f"{file}::{symbol}: retained-path policy needs a non-empty one-line reason "
                "and must not also be identity",
            )
        return "unrelated_path_text"
    if sym.endswith("_directory") and sym not in SQL_IDENTITY_COLUMNS:
        fail(
            "census-drift",
            f"unclassified SQL identity column {symbol!r} in {file}\n"
            f"remedy: review {symbol!r}, then either add {sym!r} to SQL_IDENTITY_COLUMNS "
            "in scripts/census-drift.py as identity, or add "
            f"{sym!r}: '<one-line reason>' to SQL_RETAINED_PATH_COLUMNS as retained-path text. "
            "Regenerating inventory does not classify a new storage identity.",
        )
    if sym in SQL_IDENTITY_COLUMNS or sym.endswith("_directory") or sym == "directory":
        # Index vs column vs predicate heuristics from surrounding text.
        if re.search(rf"\bcreate\s+index\b[^;]*\b{re.escape(symbol)}\b", file_text, re.I | re.S):
            return "identity_index"
        if re.search(
            rf"\b(where|join|on|and|or)\b[^;\n]*\b{re.escape(symbol)}\b",
            file_text,
            re.I,
        ):
            return "identity_predicate"
        if re.search(
            rf"\b{re.escape(symbol)}\b\s+(TEXT|VARCHAR|BLOB)",
            file_text,
            re.I,
        ):
            return "identity_column"
        return "identity_column"
    if sym in {"origin_dir", "origin_path"} or sym.endswith("_origin_dir"):
        return "retained_origin_column"
    if sym.endswith(("_path", "_root", "_dir")) or sym in {"path", "root", "dir"}:
        return "unrelated_path_text"
    return "unrelated_path_text"


# ---------------------------------------------------------------------------
# Minimal JSON Schema subset validator (draft-2020 closed objects we need).
# Avoids a third-party dependency so the gate runs in a bare Python 3.
# ---------------------------------------------------------------------------


def _validate_schema(instance: Any, schema: dict[str, Any], path: str = "$") -> list[str]:
    errors: list[str] = []

    def err(msg: str) -> None:
        errors.append(f"{path}: {msg}")

    # $ref local only
    if "$ref" in schema:
        ref = schema["$ref"]
        if not ref.startswith("#/"):
            err(f"unsupported $ref {ref}")
            return errors
        node: Any = schema
        # Resolve against root — caller passes root via closure below.
        raise RuntimeError("internal: $ref must be pre-resolved")

    types = schema.get("type")
    if types is not None:
        allowed = types if isinstance(types, list) else [types]
        ok = False
        for t in allowed:
            if t == "object" and isinstance(instance, dict):
                ok = True
            elif t == "array" and isinstance(instance, list):
                ok = True
            elif t == "string" and isinstance(instance, str):
                ok = True
            elif t == "null" and instance is None:
                ok = True
            elif t == "integer" and isinstance(instance, int) and not isinstance(instance, bool):
                ok = True
            elif t == "number" and isinstance(instance, (int, float)) and not isinstance(instance, bool):
                ok = True
            elif t == "boolean" and isinstance(instance, bool):
                ok = True
        if not ok:
            err(f"type {type(instance).__name__} not in {allowed}")
            return errors

    if "const" in schema and instance != schema["const"]:
        err(f"const mismatch: expected {schema['const']!r}")

    if "enum" in schema and instance not in schema["enum"]:
        err(f"value {instance!r} not in enum")

    if isinstance(instance, str):
        if "minLength" in schema and len(instance) < schema["minLength"]:
            err(f"string shorter than minLength {schema['minLength']}")
        if "pattern" in schema and re.search(schema["pattern"], instance) is None:
            err(f"string does not match pattern {schema['pattern']}")

    if isinstance(instance, list):
        if "minItems" in schema and len(instance) < schema["minItems"]:
            err(f"array shorter than minItems {schema['minItems']}")
        if schema.get("uniqueItems"):
            # JSON-comparable uniqueness
            seen = []
            for item in instance:
                if item in seen:
                    err("array items are not unique")
                    break
                seen.append(item)
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for i, item in enumerate(instance):
                errors.extend(validate_against(item, item_schema, f"{path}[{i}]"))

    if isinstance(instance, dict):
        req = schema.get("required") or []
        for key in req:
            if key not in instance:
                err(f"missing required property {key!r}")
        props = schema.get("properties") or {}
        addl = schema.get("additionalProperties", True)
        for key, value in instance.items():
            if key in props:
                errors.extend(validate_against(value, props[key], f"{path}.{key}"))
            elif addl is False:
                err(f"unknown property {key!r}")
            elif isinstance(addl, dict):
                errors.extend(validate_against(value, addl, f"{path}.{key}"))

        for clause in schema.get("allOf") or []:
            errors.extend(validate_against(instance, clause, path))

        if "if" in schema:
            if_errs = validate_against(instance, schema["if"], path)
            if not if_errs:
                then_schema = schema.get("then")
                if then_schema:
                    errors.extend(validate_against(instance, then_schema, path))
            else:
                else_schema = schema.get("else")
                if else_schema:
                    errors.extend(validate_against(instance, else_schema, path))

    return errors


_ROOT_SCHEMA: dict[str, Any] | None = None


def _resolve_refs(node: Any, root: dict[str, Any]) -> Any:
    if isinstance(node, dict):
        if set(node.keys()) == {"$ref"}:
            ref = node["$ref"]
            assert ref.startswith("#/")
            cur: Any = root
            for part in ref[2:].split("/"):
                cur = cur[part]
            return _resolve_refs(cur, root)
        return {k: _resolve_refs(v, root) for k, v in node.items()}
    if isinstance(node, list):
        return [_resolve_refs(v, root) for v in node]
    return node


def load_schema() -> dict[str, Any]:
    global _ROOT_SCHEMA
    if _ROOT_SCHEMA is not None:
        return _ROOT_SCHEMA
    if not SCHEMA_PATH.is_file():
        fail("census-drift", f"schema missing: {SCHEMA_PATH.relative_to(ROOT)}")
    raw = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    # Keep $defs for documentation; validate with refs resolved.
    resolved = _resolve_refs(raw, raw)
    _ROOT_SCHEMA = resolved
    return resolved


def validate_against(instance: Any, schema: dict[str, Any], path: str = "$") -> list[str]:
    # Local $ref already resolved in load_schema; handle nested unresolved copies.
    if isinstance(schema, dict) and "$ref" in schema and len(schema) == 1:
        root = load_schema()
        schema = _resolve_refs(schema, root if _ROOT_SCHEMA else schema)
    return _validate_schema(instance, schema, path)


def glob_match(path: str, pattern: str) -> bool:
    """Match repository-relative paths against simple ** / * fence patterns."""
    # Normalize
    path = path.replace("\\", "/")
    pattern = pattern.replace("\\", "/")
    if pattern.endswith("/**"):
        prefix = pattern[:-3]
        return path == prefix or path.startswith(prefix + "/")
    if "*" in pattern:
        # Convert to regex: ** not used mid-pattern in our fences except trailing.
        rx = re.escape(pattern).replace(r"\*\*", "<<<DD>>>").replace(r"\*", "[^/]*")
        rx = rx.replace("<<<DD>>>", ".*")
        return re.fullmatch(rx, path) is not None
    return path == pattern


def slices_for_file(path: str) -> list[str]:
    owners: list[str] = []
    for slice_id, patterns in SLICE_FENCES.items():
        for pattern in patterns:
            if slice_id == "slice-1-census-and-gate" and path in SLICE1_EXCLUSIONS:
                continue
            if glob_match(path, pattern):
                # slice-1 exclusion for d1 contract even under **
                if (
                    slice_id == "slice-1-census-and-gate"
                    and path == "test-fixtures/census/d1-resolve-contract.json"
                ):
                    continue
                owners.append(slice_id)
                break
    return owners


def validate_schema_phase(census: dict[str, Any]) -> None:
    schema = load_schema()
    errors = validate_against(census, schema, "$")
    if errors:
        preview = "\n  ".join(errors[:20])
        more = f"\n  ... and {len(errors) - 20} more" if len(errors) > 20 else ""
        fail("census-drift", f"schema disagreement:\n  {preview}{more}")


def validate_uniqueness(entries: list[dict[str, Any]]) -> None:
    seen_ids: dict[str, int] = {}
    seen_file_symbol: dict[tuple[str, str], str] = {}
    for entry in entries:
        sid = entry["stable_id"]
        if sid in seen_ids:
            fail("census-drift", f"duplicate stable_id: {sid}")
        seen_ids[sid] = 1
        key = (entry["file"], entry["symbol"])
        if key in seen_file_symbol:
            fail(
                "census-drift",
                f"ambiguous mapping for {key[0]}::{key[1]}: "
                f"{seen_file_symbol[key]} and {sid}",
            )
        seen_file_symbol[key] = sid


def validate_compatibility_and_refs(entries: list[dict[str, Any]]) -> None:
    by_id = {e["stable_id"]: e for e in entries}
    for entry in entries:
        sid = entry["stable_id"]
        # The directory-to-project cutover is complete: no entry may still be in
        # a compatibility window, so these fields stay null.
        for field in ("retirement_group", "compatibility_kind", "caller_module_id", "lifecycle_source_id"):
            if entry.get(field) is not None:
                fail("census-drift", f"{sid}: {field} names a retired compatibility window")

        lss = entry.get("legacy_scope_source")
        if lss is not None and lss != "active_binding" and lss not in by_id:
            fail("census-drift", f"{sid}: legacy_scope_source unresolved: {lss}")

        for ref in entry.get("call_chain_source_ids") or []:
            if ref not in by_id:
                fail("census-drift", f"{sid}: call_chain_source_ids unresolved: {ref}")

        rpu = entry.get("retained_path_use")
        if rpu is not None and rpu not in RETAINED_PATH_PERMANENT:
            fail("census-drift", f"{sid}: unknown retained_path_use token {rpu}")


def validate_slice_fences(entries: list[dict[str, Any]]) -> None:
    # Fence overlap check for patterns that could claim the same path.
    # Evaluate against every entry file plus a synthetic probe set.
    probe_files = {e["file"] for e in entries}
    probe_files.update(SLICE1_EXCLUSIONS)
    for path in sorted(probe_files):
        owners = slices_for_file(path)
        if len(owners) > 1:
            fail(
                "census-drift",
                f"path belongs to more than one resolved fence: {path} -> {owners}",
            )

    for entry in entries:
        sid = entry["stable_id"]
        path = entry["file"]
        ws = entry.get("writing_slice")
        owners = slices_for_file(path)

        if ws is None:
            # Non-implementation inventory only.
            if entry.get("lifetime") not in {"inventory_only", "migration_sql", "removed_site"}:
                # Allow retained-path-only inventory outside fences.
                if entry.get("create_update_classification") != "retained_path_only":
                    fail(
                        "census-drift",
                        f"{sid}: writing_slice null only for non-implementation inventory",
                    )
            continue

        if ws not in SLICE_DEPS:
            fail("census-drift", f"{sid}: unknown writing_slice {ws}")
        if path in SLICE1_EXCLUSIONS and ws == "slice-1-census-and-gate":
            fail("census-drift", f"{sid}: d1-resolve-contract.json is excluded from slice-1 fence")
        if ws not in owners and not any(glob_match(path, p) for p in SLICE_FENCES[ws]):
            # Re-check with exclusion logic
            if not (ws in owners):
                fail(
                    "census-drift",
                    f"{sid}: file {path} lies outside writing_slice fence {ws}",
                )

        # Dependency arrays: none on entries today; slice graph is static above.
        for dep in SLICE_DEPS[ws]:
            if dep not in SLICE_DEPS:
                fail("census-drift", f"dependency graph references unknown slice {dep}")


def validate_symbols_and_hits(entries: list[dict[str, Any]], hits: list[Hit]) -> None:
    by_file_symbol = {(e["file"], e["symbol"]): e for e in entries}
    entry_files = {e["file"] for e in entries}

    # Stale / unresolved: every entry file must be readable and contain symbol.
    for entry in entries:
        sid = entry["stable_id"]
        rel = entry["file"]
        path = ROOT / rel
        if not path.is_file():
            # removed_site entries may point at intentionally absent symbols after
            # a later slice deletes them; until then the file must exist.
            if entry.get("lifetime") == "removed_site":
                continue
            fail("census-drift", f"{sid}: stale entry, file missing: {rel}")
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            fail("census-drift", f"{sid}: unreadable file {rel}: {exc}")
        symbol = entry["symbol"]
        # Accept symbol as identifier occurrence or SQL column spelling.
        if not re.search(rf"\b{re.escape(symbol)}\b", text):
            if entry.get("lifetime") == "removed_site":
                continue
            fail("census-drift", f"{sid}: unresolved symbol {symbol!r} in {rel}")

        # test_id presence for implementation-bearing entries
        if entry.get("writing_slice") is not None and entry.get("test_id") is None:
            if entry.get("lifetime") not in {"inventory_only", "migration_sql"}:
                # Allow deferred tests only for pure inventory; implementation sites need ids.
                if entry.get("create_update_classification") not in {
                    "retained_path_only",
                    "n_a",
                }:
                    fail("census-drift", f"{sid}: absent test_id for implementation entry")

    # Uncatalogued hits: every distinct (file, symbol) from the scan must appear.
    hit_pairs = {(h.file, h.symbol) for h in hits}
    missing = sorted(hit_pairs - set(by_file_symbol))
    if missing:
        preview = ", ".join(f"{f}::{s}" for f, s in missing[:15])
        more = f" (+{len(missing) - 15} more)" if len(missing) > 15 else ""
        fail(
            "census-drift",
            f"inventory builder omitted scanner hits: {preview}{more}",
        )

    # Entries whose symbols no longer match closed rules and are not removed_site
    # are stale catalog noise only when the file is still in scan roots.
    scan_set = set(tracked_scan_files())
    for (f, sym), entry in by_file_symbol.items():
        if f not in scan_set:
            continue
        if entry.get("lifetime") == "removed_site":
            continue
        kind = file_kind(f)
        if not token_matches(sym, kind):
            # Named event-routing tokens may be catalogued for reintroduction
            # detection even when the closed generic rule would not match a
            # future rename; keep them if listed in NAMED_MATCH_TOKENS.
            if sym not in NAMED_MATCH_TOKENS:
                fail(
                    "census-drift",
                    f"{entry['stable_id']}: stale entry, symbol no longer matches "
                    f"closed token rules: {sym}",
                )

    # SQL classification consistency for .sql entries
    for entry in entries:
        if not entry["file"].endswith(".sql"):
            if entry.get("sql_classification") is not None:
                fail(
                    "census-drift",
                    f"{entry['stable_id']}: sql_classification only valid for SQL files",
                )
            continue
        sc = entry.get("sql_classification")
        if sc is None:
            fail("census-drift", f"{entry['stable_id']}: SQL entry missing sql_classification")


def validate_owner_completeness(entries: list[dict[str, Any]]) -> None:
    """Require each identity-bearing entry to have a conversion or retention owner."""
    violations: list[str] = []
    for entry in entries:
        if entry.get("create_update_classification") not in IDENTITY_BEARING_CLASSIFICATIONS:
            continue
        if entry.get("writing_slice") is not None or entry.get("retained_path_use") is not None:
            continue
        violations.append(f"{entry['stable_id']}: missing writing_slice, retained_path_use")

    if violations:
        fail(
            "census-drift",
            "identity entries need a writing_slice owner or retained_path_use:\n  "
            + "\n  ".join(violations),
        )


# ---------------------------------------------------------------------------
# Scanner fixtures (match / non-match) and root-wide TS coverage proof
# ---------------------------------------------------------------------------


def run_scanner_fixtures() -> None:
    phase = "census-drift"
    if not SCANNER_FIXTURES_DIR.is_dir():
        fail(phase, f"scanner fixtures missing: {SCANNER_FIXTURES_DIR.relative_to(ROOT)}")

    match_rs = (SCANNER_FIXTURES_DIR / "rust_match_tokens.txt").read_text(encoding="utf-8")
    nonmatch_rs = (SCANNER_FIXTURES_DIR / "rust_nonmatch_tokens.txt").read_text(encoding="utf-8")
    match_ts = (SCANNER_FIXTURES_DIR / "ts_match_tokens.txt").read_text(encoding="utf-8")
    nonmatch_ts = (SCANNER_FIXTURES_DIR / "ts_nonmatch_tokens.txt").read_text(encoding="utf-8")

    def lines(text: str) -> list[str]:
        return [ln.strip() for ln in text.splitlines() if ln.strip() and not ln.startswith("#")]

    for tok in lines(match_rs):
        if tok in NAMED_MATCH_TOKENS:
            continue
        if not rust_token_matches(tok):
            fail(phase, f"rust match fixture failed for token {tok!r}")

    for tok in lines(nonmatch_rs):
        if rust_token_matches(tok):
            fail(phase, f"rust non-match fixture failed for token {tok!r}")

    for tok in lines(match_ts):
        if not typescript_token_matches(tok):
            fail(phase, f"typescript match fixture failed for token {tok!r}")

    for tok in lines(nonmatch_ts):
        if typescript_token_matches(tok):
            fail(phase, f"typescript non-match fixture failed for token {tok!r}")

    # Named tokens required by acceptance criteria must appear in fixture files.
    all_fixture_text = match_rs + "\n" + match_ts + "\n" + nonmatch_rs + "\n" + nonmatch_ts
    for name in FIXTURE_REQUIRED_TOKENS:
        if name not in all_fixture_text:
            fail(phase, f"scanner fixtures missing required token {name!r}")



def run_wire_tolerance_fixtures() -> None:
    phase = "census-drift"
    if not WIRE_TOLERANCE_DIR.is_dir():
        fail(phase, f"wire-tolerance fixtures missing: {WIRE_TOLERANCE_DIR.relative_to(ROOT)}")

    required = [
        "identity_aware_bind_accept.json",
        "bind_with_project_id_refuse.json",
        "project_id_shape_request.json",
    ]
    for name in required:
        path = WIRE_TOLERANCE_DIR / name
        if not path.is_file():
            fail(phase, f"wire-tolerance fixture missing: {name}")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            fail(phase, f"wire-tolerance fixture unparseable {name}: {exc}")
        if data.get("schema") != "directory-to-project-wire-tolerance-v1":
            fail(phase, f"{name}: schema must be directory-to-project-wire-tolerance-v1")
        for key in ("id", "kind", "request", "expected"):
            if key not in data:
                fail(phase, f"{name}: missing field {key}")
        expected = data["expected"]
        if "outcome" not in expected:
            fail(phase, f"{name}: expected.outcome required")

    # Structural assertions that encode wire-tolerance rules without runtime.
    refuse = json.loads((WIRE_TOLERANCE_DIR / "bind_with_project_id_refuse.json").read_text())
    if refuse["expected"]["outcome"] != "bind_wire_shape_invalid":
        fail(phase, "bind carrying project_id must expect bind_wire_shape_invalid")
    if "project_id" not in refuse["request"]:
        fail(phase, "refuse fixture must carry project_id on the request")

    identity = json.loads((WIRE_TOLERANCE_DIR / "identity_aware_bind_accept.json").read_text())
    if identity["request"].get("routeIdentityVersion") != "project-id-v1":
        fail(phase, "identity-aware bind fixture requires routeIdentityVersion project-id-v1")
    if "project_id" in identity["request"]:
        fail(phase, "identity-aware bind request must not carry project_id")



def run_self_checks() -> None:
    """Non-vacuity checks for token matchers."""
    assert rust_token_matches("directory")
    assert rust_token_matches("origin_dir")
    assert rust_token_matches("caller_directory")
    assert rust_token_matches("project_root")
    assert rust_token_matches("canonical_root")
    assert rust_token_matches("root")
    assert not rust_token_matches("project")
    assert not rust_token_matches("pathname")
    assert not rust_token_matches("routeIdentityKey")  # camelCase is TS rule

    assert typescript_token_matches("projectRoot")
    assert typescript_token_matches("routeProjectRoot")
    assert typescript_token_matches("projectRootExists")
    assert typescript_token_matches("stableProjectRoot")
    assert typescript_token_matches("rootExisted")
    assert typescript_token_matches("filePath")
    assert not typescript_token_matches("projectId")
    assert not typescript_token_matches("moduleName")

    # routeIdentityKey path argument: the symbol itself matches via Key? No —
    # segments are route, Identity, Key — does not match. Catalogued as named.
    assert not typescript_token_matches("routeIdentityKey")


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv == ["--self-test"]:
        try:
            run_self_checks()
            run_scanner_fixtures()
            run_wire_tolerance_fixtures()
        except PhaseError as exc:
            print(f"census-drift: FAILED phase={exc.phase}: {exc.message}", file=sys.stderr)
            return 1
        print("census-drift: self-test ok")
        return 0

    try:
        run_self_checks()
        run_scanner_fixtures()
        run_wire_tolerance_fixtures()

        hits = scan_repository()
        if not hits:
            fail("census-drift", "scanner produced zero hits — token rules or roots broken")
        census = build_census(hits, sys.modules[__name__])
        validate_schema_phase(census)
        entries = census.get("entries")
        if not isinstance(entries, list):
            fail("census-drift", "census.entries must be an array")

        validate_uniqueness(entries)
        validate_compatibility_and_refs(entries)
        validate_slice_fences(entries)

        validate_symbols_and_hits(entries, hits)
        validate_owner_completeness(entries)

    except PhaseError as exc:
        print(f"census-drift: FAILED phase={exc.phase}: {exc.message}", file=sys.stderr)
        return 1
    except subprocess.CalledProcessError as exc:
        print(f"census-drift: FAILED phase=census-drift: git ls-files failed: {exc}", file=sys.stderr)
        return 1

    print(
        f"census-drift: ok entries={len(entries)} hits={len(hits)} "
        f"scan_files={len(tracked_scan_files())}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
