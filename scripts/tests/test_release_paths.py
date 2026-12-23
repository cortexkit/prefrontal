"""Exercise the renaming of build folders and the check of the finished program."""

import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from scripts.release import release_paths


HOME = "C:\\Program Files\\.cargo"
SHORT_NAMES = {"Program Files": "PROGRA~1", ".cargo": "CARGO~1"}


def short(path):
    """Shorten as Windows does, keeping the separator of the path it was given."""
    separator = "\\" if "\\" in path else "/"
    return separator.join(SHORT_NAMES.get(part, part) for part in path.split(separator))


def unchanged(path):
    return path


class ReleasePaths(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.temp = Path(temp.name).resolve()

    def linked_folders(self):
        """Return a checkout, a compiler folder and an environment that reach folders through links."""
        for name in ("disk/checkout", "disk/output", "disk/cargo", "disk/rust"):
            (self.temp / name).mkdir(parents=True)
        os.symlink(self.temp / "disk", self.temp / "link")
        os.symlink(self.temp / "disk/output", self.temp / "disk/checkout/target")
        link = self.temp / "link"
        return str(link / "checkout"), str(link / "rust"), {"CARGO_HOME": str(link / "cargo")}

    def test_folders_are_named_as_given_and_with_links_resolved(self):
        found = release_paths.folders(*self.linked_folders())
        self.assertEqual(found, {
            f"{self.temp}/link/checkout": "/prefrontal",
            f"{self.temp}/disk/checkout": "/prefrontal",
            f"{self.temp}/link/checkout/target": "/prefrontal/target",
            f"{self.temp}/disk/output": "/prefrontal/target",
            f"{self.temp}/link/cargo": "/cargo",
            f"{self.temp}/disk/cargo": "/cargo",
            f"{self.temp}/link/rust": "/rust",
            f"{self.temp}/disk/rust": "/rust",
        })

    def test_cargo_home_defaults_to_the_user_folder(self):
        with patch.object(Path, "home", return_value=self.temp):
            self.assertEqual(release_paths.folders("/checkout", "/rust-1", {})[f"{self.temp}/.cargo"], "/cargo")

    def test_configuration_renames_every_spelling_and_the_inner_folder_wins(self):
        checkout = "C:\\Program Files\\.cargo\\checkout"
        flags = release_paths.remap_flags({checkout: "/prefrontal", HOME: "/cargo"}, short)
        table, rustflags = release_paths.config("x86_64-pc-windows-msvc", flags).splitlines()
        self.assertEqual(table, "[target.x86_64-pc-windows-msvc]")
        # TOML and JSON write a list of these strings the same way.
        self.assertEqual(json.loads(rustflags[len("rustflags = "):]), flags)
        self.assertCountEqual(flags, [
            "--remap-path-prefix=" + rename for rename in (
                "C:\\Program Files\\.cargo=/cargo",
                "C:/Program Files/.cargo=/cargo",
                "C:\\PROGRA~1\\CARGO~1=/cargo",
                "C:/PROGRA~1/CARGO~1=/cargo",
                "C:\\Program Files\\.cargo\\checkout=/prefrontal",
                "C:/Program Files/.cargo/checkout=/prefrontal",
                "C:\\PROGRA~1\\CARGO~1\\checkout=/prefrontal",
                "C:/PROGRA~1/CARGO~1/checkout=/prefrontal",
            )
        ])
        # rustc takes the last prefix that matches.
        for home in (HOME, short(HOME)):
            self.assertLess(flags.index(f"--remap-path-prefix={home}=/cargo"),
                            flags.index(f"--remap-path-prefix={home}\\checkout=/prefrontal"))

    def test_the_folder_of_zig_is_read_from_both_formats_of_its_settings(self):
        zig = self.temp / "zig"
        for settings in ('{\n "zig_exe": "/zig",\n "lib_dir": "/opt/zig-1/lib"\n}',
                         '.{\n    .zig_exe = "/zig",\n    .lib_dir = "/opt/zig-1/lib",\n}'):
            with self.subTest(settings=settings):
                zig.write_text(f"#!/bin/sh\ntest \"$*\" = env || exit 2\ncat <<'END'\n{settings}\nEND\n", encoding="utf-8")
                zig.chmod(0o755)
                environment = {"CARGO_ZIGBUILD_ZIG_PATH": str(zig)}
                self.assertEqual(release_paths.zig_folders(environment)["/opt/zig-1/lib"], "/zig")
        zig.write_text("#!/bin/sh\necho '.lib_dir = \"../zig-1/lib\",'\n", encoding="utf-8")
        beside = os.path.join(os.path.dirname(os.getcwd()), "zig-1/lib")
        self.assertIn(beside, release_paths.zig_folders({"CARGO_ZIGBUILD_ZIG_PATH": str(zig)}))
        self.assertEqual(release_paths.zig_folders({"CARGO_ZIGBUILD_ZIG_PATH": str(self.temp / "missing")}), {})

    def test_flags_from_the_environment_stay_in_front(self):
        for environment, expected in (
            ({"RUSTFLAGS": " -C debuginfo=1  -Ctarget-feature=-crt-static"},
             "-C\x1fdebuginfo=1\x1f-Ctarget-feature=-crt-static\x1f--new"),
            ({"CARGO_ENCODED_RUSTFLAGS": "-Clink-arg=a b\x1f-Cdebuginfo=1", "RUSTFLAGS": "ignored"},
             "-Clink-arg=a b\x1f-Cdebuginfo=1\x1f--new"),
            ({"CARGO_ENCODED_RUSTFLAGS": "", "RUSTFLAGS": "ignored"}, "--new"),
        ):
            with self.subTest(environment=environment):
                self.assertEqual(release_paths.encoded_rustflags(["--new"], environment), expected)

    def test_c_flags_fit_the_compiler_and_keep_the_active_ones(self):
        home = str(self.temp / ".cargo")
        shorter = str(self.temp / "CARGO~1")
        cases = (
            ("x86_64-pc-windows-msvc", {}, f"-d1trimfile:{home} -d1trimfile:{shorter}"),
            ("aarch64-pc-windows-msvc", {},
             f"-clang:-fmacro-prefix-map={home}=/cargo -clang:-fmacro-prefix-map={shorter}=/cargo"),
            ("x86_64-pc-windows-msvc", {"CFLAGS": "/guard:cf"},
             f"/guard:cf -d1trimfile:{home} -d1trimfile:{shorter}"),
            ("x86_64-pc-windows-msvc", {"CFLAGS": "/unused", "AWS_LC_SYS_CFLAGS": "/guard:cf"},
             f"/guard:cf -d1trimfile:{home} -d1trimfile:{shorter}"),
        )
        for target, environment, expected in cases:
            with self.subTest(target=target, environment=environment):
                environment = {"CARGO_HOME": home, **environment}
                self.assertEqual(release_paths.cflags(target, environment, short), expected)
        with self.assertRaisesRegex(SystemExit, "must not have a space"):
            release_paths.cflags("x86_64-pc-windows-msvc", {"CARGO_HOME": str(self.temp / "a user")}, unchanged)

    def test_the_check_finds_every_windows_spelling(self):
        for spelling in (
            "C:\\Program Files\\.cargo",
            "C:/Program Files/.cargo",
            "C:\\\\Program Files\\\\.cargo",
            "c:\\program files/.cargo",
            "C:\\PROGRA~1\\CARGO~1",
            "C:\\PROGRA~1\\.cargo",
            "C:/Program Files/CARGO~1",
        ):
            with self.subTest(spelling=spelling):
                program = b"\0message" + f"{spelling}\\registry\\a.c".encode() + b"\0\xff"
                expected = [(HOME, 1, f"{spelling}\\registry\\a.c")]
                self.assertEqual(release_paths.remaining(program, {HOME: "/cargo"}, short), expected)
                # Wide characters, at an odd position.
                program = b"\0\xff\xff" + f"{spelling}\\registry\\a.c".encode("utf-16-le") + b"\0\0"
                self.assertEqual(release_paths.remaining(program, {HOME: "/cargo"}, short), expected)
        clean = b"/cargo/registry/a.rs\0D:\\Other\\.cargo\\registry\0"
        self.assertEqual(release_paths.remaining(clean, {HOME: "/cargo"}, short), [])

    def run_main(self, *arguments):
        output, errors = io.StringIO(), io.StringIO()
        output.reconfigure = lambda **_: None
        with patch.object(sys, "argv", ["release_paths.py", *arguments]), \
                redirect_stdout(output), redirect_stderr(errors):
            return release_paths.main(), output.getvalue(), errors.getvalue()

    def test_check_refuses_a_program_and_names_the_folder(self):
        checkout, rust, environment = self.linked_folders()
        program = self.temp / "ck-prefrontal"
        compiler = type("Result", (), {"stdout": rust + "\n"})
        with patch.object(release_paths.subprocess, "run", return_value=compiler), \
                patch.object(os, "getcwd", return_value=checkout), \
                patch.dict(os.environ, environment):
            program.write_bytes(b"/cargo/registry/src/a.rs\0/prefrontal/crates/b.rs\0")
            status, output, errors = self.run_main("check", str(program))
            self.assertEqual((status, errors), (0, ""))
            self.assertIn("build folders: none", output)
            for folder in (f"{self.temp}/disk/cargo", f"{self.temp}/disk/output", checkout, rust):
                with self.subTest(folder=folder):
                    program.write_bytes(b"\0" + f"{folder}/x.rs".encode() + b"\0" + f"{folder}/y.rs".encode())
                    status, output, errors = self.run_main("check", str(program))
                    self.assertEqual((status, output), (1, ""))
                    self.assertIn(f"names the build folder {folder} in 2 places, first in: {folder}/x.rs", errors)

    def test_unknown_commands_print_the_usage(self):
        for arguments in ((), ("check",), ("config",), ("rustflags", "extra"), ("remove", "x")):
            with self.subTest(arguments=arguments):
                status, output, errors = self.run_main(*arguments)
                self.assertEqual((status, output), (2, ""))
                self.assertIn("release_paths.py check <program>", errors)


if __name__ == "__main__":
    unittest.main()
