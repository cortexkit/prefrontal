import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("test_package_features", ROOT / "scripts/test-package-features.py")
assert spec is not None and spec.loader is not None
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


class TestPackageFeatures(unittest.TestCase):
    def workspace(self, directory, features):
        """The two packages over one dependency, which the tests' package asks for with `features`."""
        root = Path(directory).resolve()
        (root / "Cargo.toml").write_text(
            f'[workspace]\nresolver = "2"\nmembers = ["dep", "{gate.LIBRARY}", "{gate.TESTS}"]\n')
        manifests = {
            "dep": "[features]\nfixtures = []\n",
            gate.LIBRARY: '[features]\nfault-seams = []\ntest-support = []\n\n[dependencies]\ndep = { path = "../dep" }\n\n'
                          '[dev-dependencies]\ndep = { path = "../dep", features = ["fixtures"] }\n',
            gate.TESTS: f'[dev-dependencies]\n{gate.LIBRARY} = {{ path = "../{gate.LIBRARY}", '
                        'features = ["fault-seams", "test-support"] }\n'
                        f'dep = {{ path = "../dep", features = {json.dumps(features)} }}\n',
        }
        for name, body in manifests.items():
            (root / name / "src").mkdir(parents=True)
            (root / name / "src/lib.rs").touch()
            (root / name / "Cargo.toml").write_text(
                f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n\n{body}')
        subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=root, check=True, capture_output=True)
        return gate.resolve(gate.LIBRARY, root), gate.resolve(gate.TESTS, root)

    def test_same_features_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(gate.differences(*self.workspace(directory, ["fixtures"])), [])

    def test_a_feature_only_one_package_turns_on_is_named(self):
        with tempfile.TemporaryDirectory() as directory:
            errors = gate.differences(*self.workspace(directory, []))
        self.assertEqual(len(errors), 1, errors)
        self.assertRegex(errors[0], r"^dep v0\.1\.0 .*builds it with \[fixtures\], .* with \[\]$")

    def test_a_second_set_for_build_scripts_counts(self):
        library = gate.parse("libc v1|std\nlibc v1|\nlibc v1| (*)\n")
        self.assertEqual(library, {"libc v1": {"std", ""}})
        self.assertTrue(gate.differences(library, gate.parse("libc v1|std\n")))


if __name__ == "__main__":
    unittest.main()
