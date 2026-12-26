#!/usr/bin/env python3
"""Fixture tests for the Rust module reachability census."""
from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "unreachable-modules.py"


class UnreachableModulesTest(unittest.TestCase):
    def run_gate(
        self, files: dict[str, str], allowlist: str = ""
    ) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory(prefix="unreachable-modules-") as temporary:
            fixture = Path(temporary)
            self.write(fixture, "scripts/unreachable-modules.py", SCRIPT.read_text())
            self.write(fixture, "scripts/unreachable-modules.allow", allowlist)
            for relative, contents in files.items():
                self.write(fixture, relative, contents)
            subprocess.run(
                ["git", "init", "-q"], cwd=fixture, check=True, capture_output=True
            )
            subprocess.run(
                ["git", "add", "."], cwd=fixture, check=True, capture_output=True
            )
            return subprocess.run(
                ["python3", "scripts/unreachable-modules.py"],
                cwd=fixture,
                text=True,
                capture_output=True,
                check=False,
            )

    @staticmethod
    def write(root: Path, relative: str, contents: str) -> None:
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents)

    @staticmethod
    def wiring_fixture(declaration: str) -> dict[str, str]:
        return {
            "crates/prefrontal-core/src/lib.rs": "pub mod feature;\n",
            "crates/prefrontal-core/src/feature.rs": "pub fn run() {}\n",
            "crates/prefrontal-core-module/src/main.rs": (
                f"{declaration}\nfn main() {{}}\n"
            ),
            "crates/prefrontal-core-module/src/bridge.rs": (
                "pub fn run() { prefrontal_core::feature::run(); }\n"
            ),
        }

    def test_test_only_wiring_is_rejected(self) -> None:
        test_only = self.run_gate(
            self.wiring_fixture("#[cfg(test)]\nmod bridge;")
        )
        self.assertNotEqual(test_only.returncode, 0, test_only.stdout + test_only.stderr)
        self.assertIn("prefrontal-core/feature", test_only.stderr)

        enclosed = self.wiring_fixture(
            '#[cfg(test)]\nmod tests {\n    #[path = "bridge.rs"]\n    mod bridge;\n}'
        )
        enclosed_result = self.run_gate(enclosed)
        self.assertNotEqual(
            enclosed_result.returncode,
            0,
            enclosed_result.stdout + enclosed_result.stderr,
        )
        self.assertIn("prefrontal-core/feature", enclosed_result.stderr)

        file_test_only = self.wiring_fixture("mod bridge;")
        file_test_only["crates/prefrontal-core-module/src/bridge.rs"] = (
            "#![cfg(test)]\n"
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        )
        file_result = self.run_gate(file_test_only)
        self.assertNotEqual(
            file_result.returncode, 0, file_result.stdout + file_result.stderr
        )
        self.assertIn("prefrontal-core/feature", file_result.stderr)

        production = self.run_gate(self.wiring_fixture("mod bridge;"))
        self.assertEqual(production.returncode, 0, production.stdout + production.stderr)
        self.assertIn("every declared module is reachable", production.stdout)

    def test_binary_links_its_own_library_tree(self) -> None:
        # prefrontal-core-module ships a library and a binary; the wiring of most
        # subsystems lives in the library (manager_runtime and friends), which
        # the binary links by naming its own crate. That tree is production too.
        def fixture(lib_declaration: str) -> dict[str, str]:
            return {
                "crates/prefrontal-core/src/lib.rs": "pub mod feature;\n",
                "crates/prefrontal-core/src/feature.rs": "pub fn run() {}\n",
                "crates/prefrontal-core-module/src/main.rs": (
                    "use prefrontal_core_module::runtime;\nfn main() { runtime::run(); }\n"
                ),
                "crates/prefrontal-core-module/src/lib.rs": (
                    f"pub mod runtime;\n{lib_declaration}\n"
                ),
                "crates/prefrontal-core-module/src/runtime.rs": "pub fn run() {}\n",
                "crates/prefrontal-core-module/src/bridge.rs": (
                    "pub fn run() { prefrontal_core::feature::run(); }\n"
                ),
            }

        linked = self.run_gate(fixture("pub mod bridge;"))
        self.assertEqual(linked.returncode, 0, linked.stdout + linked.stderr)
        self.assertIn("every declared module is reachable", linked.stdout)

        test_only = self.run_gate(fixture("#[cfg(test)]\nmod bridge;"))
        self.assertNotEqual(test_only.returncode, 0, test_only.stdout + test_only.stderr)
        self.assertIn("prefrontal-core/feature", test_only.stderr)

    @staticmethod
    def library_root_fixture(root_code: str) -> dict[str, str]:
        return {
            "crates/prefrontal-core/src/lib.rs": "pub mod feature;\n",
            "crates/prefrontal-core/src/feature.rs": "pub fn run() {}\n",
            "crates/ck-prefrontal-harness/src/lib.rs": root_code,
            "crates/prefrontal-core-module/src/main.rs": (
                "fn main() { ck_prefrontal_harness::run(); }\n"
            ),
        }

    def test_library_root_references_are_reachable(self) -> None:
        result = self.run_gate(self.library_root_fixture(
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        ))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_library_root_references_are_transitive(self) -> None:
        files = self.library_root_fixture(
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        )
        files.update({
            "crates/prefrontal-core-store/src/lib.rs": "pub mod bridge;\n",
            "crates/prefrontal-core-store/src/bridge.rs": (
                "pub fn run() { ck_prefrontal_harness::run(); }\n"
            ),
            "crates/prefrontal-core-module/src/main.rs": (
                "fn main() { prefrontal_core_store::bridge::run(); }\n"
            ),
        })
        result = self.run_gate(files)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_library_root_reexports_remain_reachable(self) -> None:
        files = self.library_root_fixture(
            "pub fn run() { prefrontal_core::run(); }\n"
        )
        files["crates/prefrontal-core/src/lib.rs"] += "pub use feature::run;\n"
        result = self.run_gate(files)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_test_only_library_root_references_are_rejected(self) -> None:
        for test_code in [
            "#[cfg(test)]\nfn check() { prefrontal_core::feature::run(); }\n",
            "#[cfg(test)] mod tests {\n"
            "    fn check() { prefrontal_core::feature::run(); }\n}\n",
            "#[cfg(test)]\nuse prefrontal_core::feature;\n",
            "#[cfg(test)]\npub use prefrontal_core::feature;\n",
            "struct Store;\n#[cfg(test)]\n#[allow(dead_code)]\nimpl Store {\n"
            "    fn check() { prefrontal_core::feature::run(); }\n}\n",
        ]:
            with self.subTest(test_code=test_code):
                result = self.run_gate(self.library_root_fixture(
                    test_code + "pub fn run() {}\n"
                ))
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("prefrontal-core/feature", result.stderr)

    def test_library_root_production_after_test_item_remains_reachable(self) -> None:
        # Literal and comment braces must not close the test module early or
        # swallow the production function that follows it.
        result = self.run_gate(self.library_root_fixture(
            "#[cfg(test)]\nmod tests {\n"
            '    const PROSE: &str = r#" } { "#;\n'
            "    // }\n"
            "    fn check() {}\n}\n"
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        ))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_a_test_only_field_hides_itself_but_not_the_fields_after_it(self) -> None:
        feature = "prefrontal_core::feature::Feature"
        for hidden, visible, reachable in [
            ("std::collections::HashMap<u8, u8>", feature, True),
            (f"std::collections::HashMap<u8, {feature}>", "u8", False),
        ]:
            with self.subTest(hidden=hidden):
                result = self.run_gate(self.library_root_fixture(
                    f"pub struct Store {{\n    #[cfg(test)]\n    pub hidden: {hidden},\n"
                    f"    pub visible: {visible},\n}}\n"
                    "pub fn run() {}\n"
                ))
                self.assertEqual(result.returncode == 0, reachable, result.stderr)
        # The same in a struct value, where a `<` can be a comparison.
        result = self.run_gate(self.library_root_fixture(
            "pub fn run() {\n    let _ = Store {\n        #[cfg(test)]\n        hidden: a < b\n    };\n"
            "    prefrontal_core::feature::run();\n}\n"
        ))
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_library_root_local_module_path_expressions_are_reachable(self) -> None:
        result = self.run_gate(
            {
                "crates/ck-prefrontal-harness/src/lib.rs": """#[cfg(test)]
mod tests {
    const PROSE: &str = r#" } { "#;
    fn check(conn: &()) { super::elicitation::test_only(conn); }
}
pub mod elicitation;
pub struct Store;
impl Store {
    pub fn open(store: &Store) {
        let _sql = r#"CREATE TABLE records (
            payload TEXT DEFAULT '{}',
            note TEXT DEFAULT 'quoted'
        );
        -- braces and quotes in SQL must not hide the call: { "quoted" }
        -- elicitation::sql_only(); is text, not production wiring
        "#;
        let _options = ["atomic", "durable", "shared"];
        let _namespace = "elicitation";
        if _options.is_empty() {
            return;
        }
        let _opening = store
            .refuse_store_ahead(|| Ok(()))
            .with_conn(|conn| {
                let _transaction_label = "opening";
                conn.execute_batch("PRAGMA foreign_keys = ON;");
                elicitation::deletion_open(conn)
            });
    }
}
""",
                "crates/ck-prefrontal-harness/src/elicitation.rs": (
                    "pub fn deletion_open(_conn: &()) {}\n"
                ),
                "crates/prefrontal-core-module/src/main.rs": (
                    "fn main() { ck_prefrontal_harness::run(); }\n"
                ),
            }
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_library_root_non_code_references_are_rejected(self) -> None:
        result = self.run_gate(self.library_root_fixture(
            "// prefrontal_core::feature::run();\n"
            'const PROSE: &str = "prefrontal_core::feature::run();";\n'
            "pub fn run() {}\n"
        ))
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)

    def test_library_named_only_by_test_code_is_not_reached(self) -> None:
        files = self.library_root_fixture(
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        )
        files["crates/prefrontal-core-module/src/main.rs"] = (
            "#[cfg(test)]\nfn check() { ck_prefrontal_harness::run(); }\n"
            "fn main() {}\n"
        )
        result = self.run_gate(files)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)

    def test_unlinked_library_root_does_not_seed_references(self) -> None:
        files = self.library_root_fixture(
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        )
        files["crates/prefrontal-core-module/src/main.rs"] = "fn main() {}\n"
        result = self.run_gate(files)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)

    def test_public_module_used_only_by_a_private_one_follows_it(self) -> None:
        files = self.library_root_fixture("mod inner;\npub use inner::run;\n")
        files["crates/ck-prefrontal-harness/src/inner.rs"] = (
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        )
        result = self.run_gate(files)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        # Nothing names the private module any more, so it wires nothing.
        files["crates/ck-prefrontal-harness/src/lib.rs"] = "mod inner;\npub fn run() {}\n"
        result = self.run_gate(files)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)

    def test_library_root_does_not_reach_all_declared_modules(self) -> None:
        files = self.library_root_fixture(
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        )
        files["crates/ck-prefrontal-harness/src/lib.rs"] += "pub mod dormant;\n"
        files["crates/ck-prefrontal-harness/src/dormant.rs"] = "pub fn run() {}\n"
        result = self.run_gate(files, "ck-prefrontal-harness/dormant # not wired\n")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(
            "allowlisted unreachable module ck-prefrontal-harness/dormant",
            result.stdout,
        )

    def test_allowlisted_reachable_module_is_refused(self) -> None:
        result = self.run_gate(self.library_root_fixture(
            "pub fn run() { prefrontal_core::feature::run(); }\n"
        ), "prefrontal-core/feature # not wired\n")
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("allowlisted modules are now REACHABLE", result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)
    def test_binary_links_its_own_production_library(self) -> None:
        files = {
            "crates/prefrontal-core/src/lib.rs": "pub mod feature;\n",
            "crates/prefrontal-core/src/feature.rs": "pub fn run() {}\n",
            "crates/prefrontal-core-module/src/main.rs": (
                "use prefrontal_core_module::module;\nfn main() { module::run(); }\n"
            ),
            "crates/prefrontal-core-module/src/lib.rs": "pub mod module;\n",
            "crates/prefrontal-core-module/src/module.rs": (
                "pub fn run() { prefrontal_core::feature::run(); }\n"
            ),
        }
        linked = self.run_gate(files)
        self.assertEqual(linked.returncode, 0, linked.stdout + linked.stderr)
        self.assertIn("every declared module is reachable", linked.stdout)

        files["crates/prefrontal-core-module/src/lib.rs"] = "#[cfg(test)]\npub mod module;\n"
        test_only = self.run_gate(files)
        self.assertNotEqual(test_only.returncode, 0, test_only.stdout + test_only.stderr)
        self.assertIn("prefrontal-core/feature", test_only.stderr)

        files["crates/prefrontal-core-module/src/lib.rs"] = "pub mod module;\n"
        files["crates/prefrontal-core-module/src/main.rs"] = "fn main() {}\n"
        unlinked = self.run_gate(files)
        self.assertNotEqual(unlinked.returncode, 0, unlinked.stdout + unlinked.stderr)
        self.assertIn("prefrontal-core/feature", unlinked.stderr)

    def test_duplicate_declaration_is_refused(self) -> None:
        result = self.run_gate(
            {
                "crates/prefrontal-core-module/src/main.rs": (
                    "mod hires;\n"
                    '#[path = "hires.rs"]\n'
                    "mod host_hires;\n"
                    "fn main() {}\n"
                ),
                "crates/prefrontal-core-module/src/hires.rs": "pub fn run() {}\n",
            }
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("crates/prefrontal-core-module/src/hires.rs", result.stderr)
        self.assertIn("crates/prefrontal-core-module/src/main.rs:1", result.stderr)
        self.assertIn("crates/prefrontal-core-module/src/main.rs:3", result.stderr)
        self.assertIn(
            "declared twice; a file compiles once per declaration and its tests run once per path",
            result.stderr,
        )

    def test_path_declaration_resolves_file_and_seeds_references(self) -> None:
        result = self.run_gate(
            {
                "crates/prefrontal-core/src/lib.rs": "pub mod feature;\n",
                "crates/prefrontal-core/src/feature.rs": "pub fn run() {}\n",
                "crates/prefrontal-core-module/src/main.rs": (
                    '#[path = "sub/x.rs"]\nmod bridge;\nfn main() {}\n'
                ),
                "crates/prefrontal-core-module/src/sub/x.rs": (
                    "pub fn run() { prefrontal_core::feature::run(); }\n"
                ),
            }
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_undeclared_file_is_refused(self) -> None:
        result = self.run_gate(
            {
                "crates/prefrontal-core-module/src/main.rs": "fn main() {}\n",
                "crates/prefrontal-core-module/src/orphan.rs": "pub fn run() {}\n",
            }
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("no `mod` declaration", result.stderr)
        self.assertIn("crates/prefrontal-core-module/src/orphan.rs", result.stderr)

    def test_include_resolves_file_without_a_mod_declaration(self) -> None:
        files = self.wiring_fixture('include!("bridge.rs");')
        result = self.run_gate(files)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("every declared module is reachable", result.stdout)

        for source in [
            '// include!("bridge.rs");\nfn main() {}\n',
            'const PROSE: &str = r#"\ninclude!("bridge.rs");\n"#;\nfn main() {}\n',
        ]:
            files["crates/prefrontal-core-module/src/main.rs"] = source
            not_code = self.run_gate(files)
            self.assertNotEqual(not_code.returncode, 0, not_code.stdout + not_code.stderr)
            self.assertIn("no `mod` declaration", not_code.stderr)

    def test_manifest_dir_include_resolves_from_the_crate_root(self) -> None:
        include = 'include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/nested_tests.rs"));'
        files = {
            "crates/prefrontal-core-module/Cargo.toml": "[package]\nname = \"m\"\n",
            "crates/prefrontal-core-module/src/main.rs": "mod sub;\nfn main() {}\n",
            "crates/prefrontal-core-module/src/sub/mod.rs": f"{include}\n",
            "crates/prefrontal-core-module/src/nested_tests.rs": "pub fn run() {}\n",
        }
        result = self.run_gate(files)
        self.assertNotIn("no `mod` declaration", result.stderr, result.stdout + result.stderr)

        # The same path resolved from the including file's directory does not
        # exist, so a checker that ignored the crate root would refuse the file.
        del files["crates/prefrontal-core-module/Cargo.toml"]
        unresolved = self.run_gate(files)
        self.assertIn("no `mod` declaration", unresolved.stderr)

    def test_a_test_program_file_without_a_declaration_is_refused(self) -> None:
        tests = "crates/prefrontal-runtime-tests/tests"
        files = {
            "crates/prefrontal-core-module/src/main.rs": "fn main() {}\n",
            f"{tests}/runner.rs": "mod library;\nmod runtime_tests {\n    mod runner;\n}\n",
            f"{tests}/others.rs": (
                "mod library;\nmod runtime_tests {\n"
                '    #[path = "runner/placed.rs"]\n    mod placed;\n}\n'
            ),
            f"{tests}/library/mod.rs": "",
            f"{tests}/runtime_tests/runner.rs": "mod sends;\n",
            f"{tests}/runtime_tests/runner/sends.rs": "",
            f"{tests}/runtime_tests/runner/placed.rs": "",
            f"{tests}/runtime_tests/area/other.rs": "",
            f"{tests}/it/main.rs": "mod inbox;\n",
            f"{tests}/it/inbox.rs": "",
            f"{tests}/it/forgotten.rs": "",
        }
        shared = f"duplicate:{tests}/library/mod.rs  # one list of re-exports\n"
        refused = self.run_gate(files, shared)
        self.assertNotEqual(refused.returncode, 0, refused.stdout + refused.stderr)
        self.assertIn("no `mod` declaration", refused.stderr)
        self.assertIn(f"{tests}/runtime_tests/area/other.rs", refused.stderr)
        self.assertIn(f"{tests}/it/forgotten.rs", refused.stderr)
        for declared in ("it/main.rs", "it/inbox.rs", "runner.rs", "library/mod.rs", "sends.rs", "placed.rs"):
            self.assertNotIn(declared, refused.stderr)

        del files[f"{tests}/runtime_tests/area/other.rs"], files[f"{tests}/it/forgotten.rs"]
        accepted = self.run_gate(files, shared)
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        # A file with tests that two programs declare would run them twice.
        self.assertIn("declared twice", self.run_gate(files).stderr)

    def test_test_only_include_does_not_wire_production(self) -> None:
        result = self.run_gate(self.wiring_fixture(
            '#[cfg(test)]\nmod tests {\n    include!("bridge.rs");\n}'
        ))
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("no `mod` declaration", result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)

    def test_allowlisted_unreachable_module_prints_reason(self) -> None:
        reason = "waiting for a production composition owner"
        result = self.run_gate(
            {
                "crates/prefrontal-core/src/lib.rs": "pub mod dormant;\n",
                "crates/prefrontal-core/src/dormant.rs": "pub fn run() {}\n",
                "crates/prefrontal-core-module/src/main.rs": "fn main() {}\n",
            },
            f"prefrontal-core/dormant  # {reason}\n",
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(reason, result.stdout)
        self.assertIn("every declared module is reachable", result.stdout)

    def test_test_support_gated_module_is_test_only(self) -> None:
        for gate in [
            '#[cfg(feature = "test-support")]',
            '#[cfg(any(test, feature = "test-support"))]',
        ]:
            with self.subTest(gate=gate):
                result = self.run_gate({
                    "crates/prefrontal-core/src/lib.rs": f"{gate}\npub mod fixtures;\n",
                    "crates/prefrontal-core/src/fixtures.rs": "pub fn seed() {}\n",
                    "crates/prefrontal-core-module/src/main.rs": "fn main() {}\n",
                })
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("every declared module is reachable", result.stdout)

        # A string or comment that spells the gate is not an attribute: the
        # production reference after it still wires the module.
        for text in [
            'const GATE: &str = r#"#[cfg(feature = "test-support")]"#;\n',
            '// #[cfg(feature = "test-support")]\n',
        ]:
            with self.subTest(text=text):
                result = self.run_gate({
                    "crates/prefrontal-core/src/lib.rs": "pub mod feature;\n",
                    "crates/prefrontal-core/src/feature.rs": "pub fn run() {}\n",
                    "crates/prefrontal-core-module/src/main.rs": (
                        f"{text}fn main() {{ prefrontal_core::feature::run(); }}\n"
                    ),
                })
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("every declared module is reachable", result.stdout)

    def test_test_support_gated_wiring_is_rejected(self) -> None:
        result = self.run_gate(
            self.wiring_fixture('#[cfg(feature = "test-support")]\nmod bridge;')
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("prefrontal-core/feature", result.stderr)

    def test_production_enabled_test_support_is_refused(self) -> None:
        files = {
            "crates/prefrontal-core/src/lib.rs": (
                '#[cfg(feature = "test-support")]\npub mod fixtures;\n'
            ),
            "crates/prefrontal-core/src/fixtures.rs": "pub fn seed() {}\n",
            "crates/prefrontal-core-module/src/main.rs": "fn main() {}\n",
            "crates/prefrontal-core/Cargo.toml": (
                '[features]\ntest-support = []\n'
            ),
            "crates/prefrontal-core-module/Cargo.toml": (
                '[features]\ntest-support = ["prefrontal-core/test-support"]\n\n'
                '[dependencies]\nprefrontal-test-support = { path = "../x" }\n\n'
                '[dev-dependencies]\n'
                'prefrontal-core = { path = "../prefrontal-core", features = ["test-support"] }\n'
            ),
        }
        allowed = self.run_gate(files)
        self.assertEqual(allowed.returncode, 0, allowed.stdout + allowed.stderr)

        for manifest in [
            '[dependencies]\nprefrontal-core = { path = "../prefrontal-core", features = ["test-support"] }\n',
            '[features]\ndefault = [\n    "prefrontal-core/test-support",\n]\n',
            '[target.\'cfg(unix)\'.dependencies]\nprefrontal-core = { path = "../prefrontal-core", features = ["test-support"] }\n',
        ]:
            with self.subTest(manifest=manifest):
                refused = self.run_gate(
                    {**files, "crates/prefrontal-core-module/Cargo.toml": manifest}
                )
                self.assertNotEqual(refused.returncode, 0, refused.stdout + refused.stderr)
                self.assertIn("test-support feature is enabled outside dev-dependencies", refused.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
