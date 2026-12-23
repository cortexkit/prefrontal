"""The agent-view write check must catch a production write and only that."""

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("agent_view_writes_test", ROOT / "scripts/agent-view-writes.py")
assert SPEC and SPEC.loader
CHECK = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = CHECK
SPEC.loader.exec_module(CHECK)


class AgentViewWrites(unittest.TestCase):
    def tree(self, files):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        for name, text in files.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        return root

    def test_a_planted_production_write_is_reported(self):
        root = self.tree({
            "crates/store/src/lib.rs": "mod writer;\n",
            "crates/store/src/writer.rs": 'fn f(c: &C) { c.execute("UPDATE agent SET tag=?1", []); }\n',
        })
        self.assertEqual(CHECK.violations(root), ["crates/store/src/writer.rs:1: writes the agent view"])

    def test_name_claim_view_writes_are_reported(self):
        root = self.tree({
            "crates/store/src/lib.rs": 'fn f(c: &C) { c.execute("DELETE FROM agent_name_claim", []); }\n',
        })
        self.assertEqual(len(CHECK.violations(root)), 1)

    def test_test_only_code_and_real_tables_are_allowed(self):
        root = self.tree({
            "crates/store/src/lib.rs": (
                '#[cfg(any(test, feature = "test-support"))]\nmod fixtures;\n'
                '#[cfg(test)]\nfn g(c: &C) { c.execute("DELETE FROM agent", []); }\n'
                'fn h(c: &C) { c.execute("UPDATE agent_residence SET x=1", []); }\n'
                '// UPDATE agent SET tag=1 in a comment\n'
            ),
            "crates/store/src/fixtures.rs": 'fn f(c: &C) { c.execute("INSERT INTO agent(agent_id) VALUES(1)", []); }\n',
            "crates/store/src/area/tests.rs": 'fn f(c: &C) { c.execute("UPDATE agent SET tag=1", []); }\n',
            "crates/store/src/area_tests/seed.rs": 'fn f(c: &C) { c.execute("UPDATE agent SET tag=1", []); }\n',
        })
        self.assertEqual(CHECK.violations(root), [])


if __name__ == "__main__":
    unittest.main()
