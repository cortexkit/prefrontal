"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile, ZipInfo

from scripts.release import assets


REVISION = "a" * 40
VERSION = "0.1.0"
BINARY = "ck-prefrontal"
WINDOWS_BINARY = "ck-prefrontal.exe"
NOTICES = "THIRD-PARTY-NOTICES.md"
NOTICE_BYTES = b"# Third-party notices\n\nExample license text.\n"
WINDOWS_TARGETS = ("windows-x64", "windows-arm64")
MACOS_TARGETS = ("darwin-arm64", "darwin-x64")
TARGETS = (*MACOS_TARGETS, "linux-x64", "linux-arm64", *WINDOWS_TARGETS)
APP_PROGRAM = "CortexKit.app/Contents/MacOS/ck-prefrontal"
APP_NOTICES = "CortexKit.app/Contents/Resources/THIRD-PARTY-NOTICES.md"
APP_TICKET = "CortexKit.app/Contents/CodeResources"
READELF_2_28 = """\
Version definition section '.gnu.version_d' contains 1 entry:
  0x0000: Rev: 1  Flags: none  Index: 2  Cnt: 1  Name: GLIBC_2.38

Version needs section '.gnu.version_r' contains 1 entry:
  0x0000: Version: 1  File: libc.so.6  Cnt: 2
  0x0010:   Name: GLIBC_2.28  Flags: none  Version: 3
  0x0020:   Name: GLIBC_2.4  Flags: none  Version: 4
"""


def macos_image(target):
    cpu, subtype = {"darwin-arm64": (0x0100000C, 0), "darwin-x64": (0x01000007, 3)}[target]
    return struct.pack("<8I", 0xFEEDFACF, cpu, subtype, 2, 0, 0, 0, 0)


def windows_image(target, *, direct=(), delay=(), embedded=b""):
    """Build a one-section PE32+ image with independently located import tables."""
    machine = {"windows-x64": 0x8664, "windows-arm64": 0xAA64}[target]
    raw_size = (0x400 + len(embedded) + 0x1FF) & ~0x1FF
    data = bytearray(0x200 + raw_size)
    data[:2] = b"MZ"
    struct.pack_into("<I", data, 0x3C, 0x80)
    struct.pack_into("<4sHHIIIHH", data, 0x80, b"PE\0\0", machine, 1, 0, 0, 0, 240, 2)
    struct.pack_into("<H", data, 0x98, 0x20B)
    struct.pack_into("<II", data, 0xD0, 0x1000 + ((raw_size + 0xFFF) & ~0xFFF), 0x200)
    struct.pack_into("<I", data, 0x104, 16)
    struct.pack_into("<8sIIII", data, 0x188, b".rdata", raw_size, 0x1000, raw_size, 0x200)
    next_name = 0x400
    for entries, directory, table, stride in ((direct, 1, 0x200, 20), (delay, 13, 0x300, 32)):
        if not entries:
            continue
        struct.pack_into("<II", data, 0x108 + 8 * directory, table + 0xE00, (len(entries) + 1) * stride)
        for i, module in enumerate(entries):
            name = module.encode("ascii") + b"\0"
            offset = table + stride * i
            data[next_name:next_name + len(name)] = name
            if directory == 1:
                struct.pack_into("<5I", data, offset, 0x13D0, 0, 0, next_name + 0xE00, 0x13E0)
            else:
                struct.pack_into("<8I", data, offset, 1, next_name + 0xE00, 0x13C0, 0x13E0, 0x13D0, 0, 0, 0)
            next_name += len(name)
    data[0x600:0x600 + len(embedded)] = embedded
    return bytes(data)


class ReleaseAssets(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "source"
        self.source.mkdir()
        (self.source / NOTICES).write_bytes(NOTICE_BYTES)
        self.built = self.root / "built"

    def pack(self, target):
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target))

    def args(self, target, *, build_dir=None):
        return argparse.Namespace(directory=self.built, target=target, revision=REVISION, version=VERSION,
                                  build_dir=build_dir)

    def test_pack_and_verify_an_executable_and_notices_at_zip_root(self):
        self.build_fixture()
        archive = self.built / "ck-prefrontal-linux-x64.zip"
        with ZipFile(archive) as zipped:
            self.assertCountEqual(zipped.namelist(), [BINARY, NOTICES])
            self.assertEqual(zipped.read(NOTICES), NOTICE_BYTES)
        assets.verify_target(self.args("linux-x64"))

    def build_fixture(self, *, reported=f"{BINARY} {VERSION} {REVISION}", manifest_fields=None, causes=None):
        self.write_program(reported=reported, manifest_fields=manifest_fields, causes=causes)
        self.pack("linux-x64")

    def write_program(self, *, reported=f"{BINARY} {VERSION} {REVISION}", manifest_fields=None, causes=None):
        executable = self.source / BINARY
        manifest = {
            "module_id": "prefrontal", "module_version": VERSION,
            "provenance": {"build_git_sha": REVISION},
        }
        if manifest_fields:
            manifest.update(manifest_fields)
        if causes is None:
            causes = assets.causes_bytes()
        executable.write_text(f'''#!/usr/bin/env python3
import pathlib, sys
assert pathlib.Path(sys.argv[0]).name == "ck-prefrontal"
if sys.argv[1] == "--version":
    print({reported!r})
elif sys.argv[1] == "--manifest":
    print({json.dumps(manifest)!r})
elif sys.argv[1] == "--causes":
    sys.stdout.buffer.write({causes!r})
else:
    sys.exit(2)
''', encoding="utf-8")
        executable.chmod(0o755)

    def test_verify_refuses_a_noncanonical_cause_list_before_checksumming(self):
        self.build_fixture(causes=assets.causes_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "--causes does not match the reviewed release list"):
            assets.verify_target(self.args("linux-x64"))
        self.assertFalse((self.built / "ck-prefrontal-linux-x64.zip.sha256").exists())

    def macos_script(self):
        # The program starts only from inside its app, like one whose signature covers the app.
        return (self.source / BINARY).read_bytes().replace(b"import pathlib, sys\n", b"""import pathlib, sys
assert (pathlib.Path(__file__).parents[1] / "Info.plist").read_bytes() == b"<plist/>"
""")

    def write_app(self, changes=None, *, target="darwin-arm64", program=None, folders=None):
        """Write a macOS ZIP laid out as by the shared step. Changes map a name to its (mode, bytes), or to None."""
        contents = "CortexKit.app/Contents"
        files = {
            f"{contents}/_CodeSignature/CodeResources": (0o644, b"signature"),
            APP_PROGRAM: (0o755, macos_image(target) if program is None else program),
            f"{contents}/Resources/CortexKit.icns": (0o644, b"icon"),
            APP_NOTICES: (0o644, NOTICE_BYTES),
            f"{contents}/Info.plist": (0o644, b"<plist/>"),
            APP_TICKET: (0o644, b"ticket"),
            **(changes or {}),
        }
        if folders is None:
            folders = {f"{parent}/": stat.S_IFDIR | 0o755 for parent in (
                "CortexKit.app", contents, f"{contents}/_CodeSignature", f"{contents}/MacOS", f"{contents}/Resources")}
        self.built.mkdir(exist_ok=True)
        path = self.built / f"{BINARY}-{target}.zip"
        with ZipFile(path, "w") as archive:
            entries = [*((name, mode, b"") for name, mode in folders.items()),
                       *((name, *file) for name, file in files.items() if file is not None)]
            for name, mode, data in entries:
                member = ZipInfo(name)
                member.create_system = 3
                member.external_attr = (mode if stat.S_IFMT(mode) else stat.S_IFREG | mode) << 16
                archive.writestr(member, data)
        return path

    @patch.object(assets, "check_macos_header")
    @patch.object(assets, "check_macos_links")
    def test_verify_starts_the_macos_program_inside_its_app(self, _links, _header):
        self.write_program()
        for target in MACOS_TARGETS:
            for name, ticket in (("notarized", {}), ("rehearsal", {APP_TICKET: None})):
                with self.subTest(target=target, ticket=name):
                    archive = self.write_app(ticket, target=target, program=self.macos_script())
                    assets.verify_target(self.args(target))
                    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
                    self.assertEqual(archive.with_suffix(".zip.sha256").read_bytes(),
                                     f"{digest}  {archive.name}\n".encode())
        with self.subTest("folders without entries of their own"):
            self.write_app(folders={}, program=self.macos_script())
            assets.verify_target(self.args("darwin-arm64"))

    @patch.object(assets, "check_macos_header")
    @patch.object(assets, "check_macos_links")
    def test_verify_refuses_a_macos_program_with_the_wrong_version(self, _links, _header):
        self.write_program(reported=f"{BINARY} 9.8.7 {REVISION}")
        self.write_app(program=self.macos_script())
        with self.assertRaisesRegex(ValueError, "unexpected --version"):
            assets.verify_target(self.args("darwin-arm64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_verify_refuses_swapped_and_universal_macos_programs(self):
        arm, intel = map(macos_image, MACOS_TARGETS)
        fat = struct.pack(">12I", 0xCAFEBABE, 2, 0x0100000C, 0, 48, len(arm), 0,
                          0x01000007, 3, 48 + len(arm), len(intel), 0) + arm + intel
        for target, program, error in (
            ("darwin-arm64", intel, "Mach-O CPU type 0x01000007 does not match darwin-arm64"),
            ("darwin-x64", arm, "Mach-O CPU type 0x0100000c does not match darwin-x64"),
            ("darwin-x64", fat, "expected a thin 64-bit Mach-O executable"),
        ):
            with self.subTest(target=target, error=error):
                self.write_app(target=target, program=program)
                with self.assertRaisesRegex(ValueError, error):
                    assets.verify_target(self.args(target))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_verify_refuses_macos_dependencies_outside_system_folders(self):
        def otool_output(argv, *, text):
            self.assertEqual(argv[:2], ["otool", "-L"])
            self.assertTrue(text)
            return f"{argv[2]}:\n\t{library} (compatibility version 1.0.0, current version 1.0.0)\n"

        with patch.object(assets, "check_binary") as start, patch.object(subprocess, "check_output", otool_output):
            for target in MACOS_TARGETS:
                self.write_app(target=target)
                for library in ("@rpath/libexample.dylib", "/opt/homebrew/lib/libexample.dylib",
                                "/usr/lib/../../opt/lib/libexample.dylib"):
                    with self.subTest(target=target, library=library):
                        with self.assertRaisesRegex(ValueError, f"non-system library: {re.escape(library)}"):
                            assets.verify_target(self.args(target))
                start.assert_not_called()
            for target, library in zip(MACOS_TARGETS, ("/usr/lib/libSystem.B.dylib",
                                                       "/System/Library/Frameworks/CoreFoundation.framework/Versions/A/CoreFoundation")):
                assets.verify_target(self.args(target))
            self.assertEqual(start.call_count, 2)

    @patch.object(assets, "check_binary")
    @patch.object(assets, "check_macos_links")
    def test_verify_checks_the_macos_helper_from_the_build_against_the_zip(self, links, start):
        target = "darwin-x64"
        main = macos_image(target) + b"program contents"
        helper = self.source / "build/prefrontal-ground/0123456789abcdef/out/prefrontal-build-slot"
        args = self.args(target, build_dir=self.source)
        self.write_app(target=target, program=main)
        with self.assertRaisesRegex(ValueError, "expected exactly one embedded prefrontal-build-slot build output"):
            assets.verify_target(args)
        helper.parent.mkdir(parents=True)
        arm_helper = macos_image("darwin-arm64") + b"helper contents"
        helper.write_bytes(arm_helper)
        self.write_app(target=target, program=main + arm_helper)
        with self.assertRaisesRegex(ValueError, r"prefrontal-build-slot: Mach-O CPU type .* does not match darwin-x64"):
            assets.verify_target(args)
        intel_helper = macos_image(target) + b"helper contents"
        helper.write_bytes(intel_helper)
        with self.assertRaisesRegex(ValueError, "does not contain the bytes of .*prefrontal-build-slot"):
            assets.verify_target(args)
        start.assert_not_called()
        self.write_app(target=target, program=main + intel_helper)
        assets.verify_target(args)
        links.assert_called_with(helper)
        start.assert_called_once()

    def test_check_binary_refuses_a_program_built_with_test_support(self):
        self.write_program()
        program = self.source / BINARY
        assets.check_binary(program, VERSION, REVISION)
        contents = program.read_bytes()
        for text in assets.TEST_SEAMS:
            with self.subTest(text):
                program.write_bytes(contents + b"# \0" + text + b"\0\n")
                with self.assertRaisesRegex(ValueError, f"only test builds may have .{re.escape(text.decode())}"):
                    assets.check_binary(program, VERSION, REVISION)

    def test_every_test_seam_is_in_its_source_behind_the_feature(self):
        # A reworded or removed seam would leave the check looking for nothing.
        gate = '#[cfg(any(test, feature = "test-support"))]'
        for text, source in assets.TEST_SEAMS.items():
            with self.subTest(text):
                lines = (assets.ROOT / source).read_text(encoding="utf-8").splitlines()
                at = next(i for i, line in enumerate(lines) if f'panic!("{text.decode()}")' in line)
                self.assertIn(gate, [line.strip() for line in lines[at - 10:at]])

    def test_verify_refuses_a_macos_zip_that_is_not_exactly_the_app(self):
        contents = "CortexKit.app/Contents"
        layout, regular = "expected only CortexKit.app with the files", "must be a nonempty regular file"
        notices, executable = "must be a regular non-executable file", "must be a regular executable"
        link = stat.S_IFLNK | 0o777
        cases = [(f"no {name}", {name: None}, None, layout) for name in sorted(assets.APP_FILES)]
        cases += [
            ("program beside the app", {BINARY: (0o755, b"program")}, None, layout),
            ("helper in the app", {f"{contents}/MacOS/prefrontal-build-slot": (0o755, b"helper")}, None, layout),
            ("Finder file", {f"__MACOSX/{contents}/._Info.plist": (0o644, b"attributes")}, None, layout),
            ("notices also at the root", {NOTICES: (0o644, NOTICE_BYTES)}, None, layout),
            ("other app", {}, {"Other.app/": stat.S_IFDIR | 0o755}, layout),
            ("link in place of a folder", {}, {f"{contents}/": link}, layout),
            ("link in place of the program", {APP_PROGRAM: (link, b"/bin/sh")}, None, regular),
            ("empty signature", {f"{contents}/_CodeSignature/CodeResources": (0o644, b"")}, None, regular),
            ("empty notices", {APP_NOTICES: (0o644, b"")}, None, regular),
            ("executable notices", {APP_NOTICES: (0o755, NOTICE_BYTES)}, None, notices),
            ("program that can't be started", {APP_PROGRAM: (0o644, b"program")}, None, executable),
        ]
        for name, changes, folders, error in cases:
            with self.subTest(name):
                self.write_app(changes, folders=folders)
                with self.assertRaisesRegex(ValueError, error):
                    assets.verify_target(self.args("darwin-arm64"))
        with self.subTest("program outside an app"):
            self.write_member("darwin-arm64", BINARY, system=3, attributes=(stat.S_IFREG | 0o755) << 16)
            with self.assertRaisesRegex(ValueError, layout):
                assets.verify_target(self.args("darwin-arm64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_only_the_shared_step_packs_for_macos(self):
        for target in MACOS_TARGETS:
            result = subprocess.run([sys.executable, str(assets.ROOT / "scripts/release/assets.py"), "pack",
                                     str(self.source), str(self.built), target], capture_output=True, text=True)
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn(f"invalid choice: '{target}'", result.stderr)
        self.assertFalse(self.built.exists())

    def test_checksum_follows_verifying_the_archived_binary(self):
        self.build_fixture()
        # Verification must run the packaged bytes, not the build output.
        (self.source / BINARY).unlink()
        assets.verify_target(self.args("linux-x64"))
        archive = self.built / "ck-prefrontal-linux-x64.zip"
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.assertEqual(archive.with_suffix(".zip.sha256").read_bytes(), f"{digest}  {archive.name}\n".encode())

    def test_bad_binary_metadata_leaves_no_checksum(self):
        correct = f"{BINARY} {VERSION} {REVISION}"
        cases = (
            (f"{BINARY} 9.8.7 {REVISION}", {}, "unexpected --version"),
            (f"{correct} (dirty)", {}, "unexpected --version"),
            (f"{BINARY} {VERSION}", {}, "unexpected --version"),
            (correct, {"module_id": "other"}, "must declare prefrontal"),
            (correct, {"module_version": "9.8.7"}, "must declare prefrontal"),
            (correct, {"provenance": {"build_git_sha": "b" * 40}}, "--manifest provenance reports"),
            (correct, {"provenance": {}}, "--manifest provenance reports None"),
        )
        for index, (reported, fields, message) in enumerate(cases):
            with self.subTest(reported=reported, fields=fields):
                self.built = self.root / f"built-{index}"
                self.build_fixture(reported=reported, manifest_fields=fields)
                with self.assertRaisesRegex(ValueError, message):
                    assets.verify_target(self.args("linux-x64"))
                self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_verify_refuses_a_zip_with_an_extra_member(self):
        self.build_fixture()
        archive = self.built / "ck-prefrontal-linux-x64.zip"
        with ZipFile(archive, "a") as zipped:
            zipped.writestr("extra-file", BINARY)
        with self.assertRaisesRegex(ValueError, "expected only a nonempty ck-prefrontal and THIRD-PARTY-NOTICES.md"):
            assets.verify_target(self.args("linux-x64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_verify_refuses_missing_empty_nested_or_executable_notices(self):
        target = "linux-x64"
        for notice_name, notice_data, notice_mode, error in (
            (None, b"", 0, "at the ZIP root"),
            (NOTICES, b"", 0o644, "at the ZIP root"),
            (f"nested/{NOTICES}", NOTICE_BYTES, 0o644, "at the ZIP root"),
            (NOTICES, NOTICE_BYTES, 0o755, "must be a regular non-executable file"),
        ):
            with self.subTest(name=notice_name, size=len(notice_data), mode=notice_mode):
                path = self.write_member(target, BINARY, system=3, attributes=(stat.S_IFREG | 0o755) << 16,
                                         notices=False)
                if notice_name is not None:
                    member = ZipInfo(notice_name)
                    member.create_system = 3
                    member.external_attr = (stat.S_IFREG | notice_mode) << 16
                    with ZipFile(path, "a") as archive:
                        archive.writestr(member, notice_data)
                with self.assertRaisesRegex(ValueError, error):
                    assets.verify_target(self.args(target))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_pack_refuses_missing_or_empty_notices(self):
        (self.source / BINARY).write_bytes(b"not probed by pack")
        notices = self.source / NOTICES
        notices.unlink()
        for present in (False, True):
            with self.subTest(present=present):
                if present:
                    notices.touch()
                with self.assertRaisesRegex(ValueError, r"THIRD-PARTY-NOTICES\.md: expected a nonempty regular file"):
                    self.pack("linux-x64")
                self.assertFalse(self.built.exists())

    def write_member(self, target, name, *, system=0, attributes=0x20, data=b"packaged bytes", notices=True):
        self.built.mkdir(exist_ok=True)
        path = self.built / f"ck-prefrontal-{target}.zip"
        member = ZipInfo(name)
        member.create_system = system
        member.external_attr = attributes
        with ZipFile(path, "w") as archive:
            archive.writestr(member, data)
            if notices:
                archive.write(self.source / NOTICES, arcname=NOTICES)
        return path

    def test_windows_verifies_the_archived_exe_before_writing_the_checksum(self):
        contents = windows_image("windows-x64", direct=("KERNEL32.dll",), delay=("ucrtbase.dll",))
        with patch.object(assets, "probe") as probe, patch.object(assets, "first_start"):
            def read_packaged_binary(executable, flag, *, raw=False):
                self.assertEqual(executable.name, WINDOWS_BINARY)
                self.assertEqual(executable.read_bytes(), contents)
                if flag == "--version":
                    return f"ck-prefrontal {VERSION} {REVISION}"
                if flag == "--causes":
                    self.assertTrue(raw)
                    return assets.causes_bytes()
                self.assertEqual(flag, "--manifest")
                return json.dumps({"module_id": "prefrontal", "module_version": VERSION,
                                   "provenance": {"build_git_sha": REVISION}})

            probe.side_effect = read_packaged_binary
            # Windows ZIP entries need not have a Unix type or executable bit.
            archive = self.write_member("windows-x64", WINDOWS_BINARY, data=contents)
            assets.verify_target(self.args("windows-x64"))
            self.assertEqual([call.args[1] for call in probe.call_args_list], ["--version", "--manifest", "--causes"])
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.assertEqual(archive.with_suffix(".zip.sha256").read_bytes(), f"{digest}  {archive.name}\n".encode())

    def test_windows_archive_rejects_bad_pe_before_native_probe_or_checksum(self):
        cases = (
            (b"not an executable", "missing PE DOS signature"),
            (windows_image("windows-arm64"), "PE machine .* does not match windows-x64"),
            (windows_image("windows-x64", delay=("VcRuNtImE140_1.dll",)), r"VcRuNtImE140_1\.dll \(delay import\)"),
        )
        with patch.object(assets, "probe") as probe:
            for contents, error in cases:
                with self.subTest(error=error):
                    self.write_member("windows-x64", WINDOWS_BINARY, data=contents)
                    with self.assertRaisesRegex(ValueError, error):
                        assets.verify_target(self.args("windows-x64"))
            probe.assert_not_called()
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_windows_archive_refuses_an_additional_pe_even_without_an_executable_extension(self):
        image = windows_image("windows-x64")
        path = self.write_member("windows-x64", WINDOWS_BINARY, data=image)
        with ZipFile(path, "a") as archive:
            archive.writestr("nested/payload.dat", image)
        with self.assertRaisesRegex(ValueError, "expected only a nonempty"):
            assets.verify_target(self.args("windows-x64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_probe_reads_utf8_and_crlf_from_a_binary(self):
        self.write_fixture("probe", '#!/bin/sh\nprintf "r\\303\\251sum\\303\\251\\r\\n"\n')
        executable = self.root / "probe"
        executable.chmod(0o755)
        result = subprocess.run(
            [sys.executable, "-c", "import sys; from scripts.release.assets import probe; "
             r'assert probe(sys.argv[1], "--manifest") == "r\u00e9sum\u00e9"', str(executable)],
            cwd=assets.ROOT, env=dict(os.environ, LC_ALL="C", PYTHONUTF8="0", PYTHONCOERCECLOCALE="0"),
            capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_verify_refuses_the_other_platforms_binary_name(self):
        for target, wrong_name, expected_name in (
            ("windows-x64", BINARY, WINDOWS_BINARY),
            ("linux-x64", WINDOWS_BINARY, BINARY),
        ):
            with self.subTest(target=target):
                self.write_member(target, wrong_name, system=3, attributes=(stat.S_IFREG | 0o755) << 16)
                with self.assertRaisesRegex(ValueError, f"expected only a nonempty {re.escape(expected_name)} and {NOTICES} at the ZIP root"):
                    assets.verify_target(self.args(target))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_verify_refuses_invalid_windows_members(self):
        for name, data in ((f"nested/{WINDOWS_BINARY}", b"packaged bytes"), (WINDOWS_BINARY, b"")):
            with self.subTest(name=name, data=data):
                self.write_member("windows-arm64", name, data=data)
                with self.assertRaisesRegex(ValueError, "at the ZIP root"):
                    assets.verify_target(self.args("windows-arm64"))
        for system, attributes in (
            (0, 0x10),  # DOS directory
            (0, 0x400),  # Windows reparse point
            (0, (stat.S_IFLNK | 0o777) << 16),
            (3, 0x20),  # Unix entry without a regular mode
        ):
            with self.subTest(system=system, attributes=attributes):
                self.write_member("windows-arm64", WINDOWS_BINARY, system=system, attributes=attributes)
                with self.assertRaisesRegex(ValueError, "must be a regular file"):
                    assets.verify_target(self.args("windows-arm64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_unix_still_requires_a_regular_file_with_the_executable_bit(self):
        for attributes in (0x20, (stat.S_IFREG | 0o644) << 16, (stat.S_IFLNK | 0o777) << 16):
            with self.subTest(attributes=attributes):
                self.write_member("linux-x64", BINARY, attributes=attributes)
                with self.assertRaisesRegex(ValueError, "must be a regular executable"):
                    assets.verify_target(self.args("linux-x64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def write_windows_build(self, target, helper, *, main=None):
        path = self.source / "build/prefrontal-ground/0123456789abcdef/out/prefrontal-build-slot.exe"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(helper)
        (self.source / WINDOWS_BINARY).write_bytes(windows_image(target, embedded=helper) if main is None else main)
        return path

    def test_windows_gate_checks_both_architectures_and_allows_inbox_imports(self):
        for target in WINDOWS_TARGETS:
            with self.subTest(target=target):
                helper = windows_image(target, delay=("api-ms-win-crt-runtime-l1-1-0.dll",))
                main = windows_image(target, direct=("KERNEL32.dll", "MSVCRT.DLL", "msvcp_win.dll", "ucrtbase.dll"),
                                     embedded=helper)
                self.write_windows_build(target, helper, main=main)
                result = subprocess.run(
                    [sys.executable, str(assets.ROOT / "scripts/release/assets.py"), "check-windows", target, str(self.source)],
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"{WINDOWS_BINARY}: {target} PE32+", result.stdout)
                self.assertIn(f"prefrontal-build-slot.exe: {target} PE32+", result.stdout)

    def test_windows_gate_rejects_bad_main_and_delay_import_only_helper(self):
        target = "windows-x64"
        args = argparse.Namespace(target=target, source=self.source)
        for module in ("VCRUNTIME140.dll", "MSVCP140_2.DLL", "CONCRT140.dll", "VCOMP140.dll",
                       "MSVCR120.dll", "vccorlib140.dll", "ucrtbased.dll"):
            with self.subTest(module=module):
                helper = windows_image(target)
                main = windows_image(target, direct=(module,), embedded=helper)
                self.write_windows_build(target, helper, main=main)
                with self.assertRaisesRegex(ValueError, rf"ck-prefrontal\.exe: .*{re.escape(module)} \(direct import\)"):
                    assets.check_windows(args)
        helper = windows_image(target, delay=("msvcp140_atomic_wait.dll",))
        self.write_windows_build(target, helper)
        with self.assertRaisesRegex(ValueError, r"prefrontal-build-slot\.exe: .*msvcp140_atomic_wait\.dll \(delay import\)"):
            assets.check_windows(args)
        self.write_windows_build(target, windows_image("windows-arm64"))
        with self.assertRaisesRegex(ValueError, r"prefrontal-build-slot\.exe: PE machine .* does not match windows-x64"):
            assets.check_windows(args)

    def test_windows_gate_requires_the_actual_embedded_helper_and_one_build_output(self):
        target = "windows-arm64"
        args = argparse.Namespace(target=target, source=self.source)
        with self.assertRaisesRegex(ValueError, "expected exactly one embedded prefrontal-build-slot.exe"):
            assets.check_windows(args)
        helper = windows_image(target, direct=("KERNEL32.dll",))
        self.write_windows_build(target, helper, main=windows_image(target) + helper)
        with self.assertRaisesRegex(ValueError, "does not contain the bytes of"):
            assets.check_windows(args)
        with self.assertRaisesRegex(ValueError, "does not contain the bytes of"):
            self.pack(target)
        self.assertFalse(self.built.exists())
        correct = self.write_windows_build(target, helper)
        # The core module's build script leaves its own copy, which isn't embedded.
        unused = self.source / "build/prefrontal-core-module/0123456789abcdef/out" / correct.name
        unused.parent.mkdir(parents=True)
        unused.write_bytes(windows_image(target, direct=("VCRUNTIME140.dll",)))
        assets.check_windows(args)
        stale = correct.parents[2] / "fedcba9876543210/out" / correct.name
        stale.parent.mkdir(parents=True)
        stale.write_bytes(helper)
        with self.assertRaisesRegex(ValueError, "expected exactly one embedded prefrontal-build-slot.exe"):
            assets.check_windows(args)

    def test_windows_gate_rejects_malformed_pe_headers_sections_and_import_tables(self):
        source = windows_image("windows-x64", direct=("KERNEL32.dll",), delay=("ucrtbase.dll",))
        for offset, field, value, error in (
            (0x3C, "I", 0xFFFFFFFF, "invalid PE signature or offset"),
            (0x98, "H", 0x10B, r"expected a PE32\+ optional header"),
            (0x96, "H", 0x2002, "unexpected PE executable characteristics"),
            (0x104, "I", 17, "invalid PE data directory count or size"),
            (0xD4, "I", 0x100, "invalid PE header size"),
            (0x19C, "I", 0xFFFF, "invalid PE raw section range"),
            (0x110, "I", 0, "invalid PE direct import directory"),
            (0x114, "I", 20, "unterminated PE direct import directory"),
            (0x20C, "I", 0x1500, "not file-backed"),
            (0x20C, "I", 0x120C, "invalid or unterminated PE import module name"),
            (0x300, "I", 2, "unsupported PE delay import attributes"),
            (0x174, "I", 32, "unterminated PE delay import directory"),
        ):
            with self.subTest(offset=hex(offset), error=error):
                data = bytearray(source)
                struct.pack_into("<" + field, data, offset, value)
                with self.assertRaisesRegex(ValueError, error):
                    assets.windows_pe.check(bytes(data), "windows-x64", WINDOWS_BINARY)
        for data in (b"MZ", source[:-1]):
            with self.subTest(length=len(data)), self.assertRaisesRegex(ValueError, "truncated|invalid PE raw section range"):
                assets.windows_pe.check(data, "windows-x64", WINDOWS_BINARY)

    def test_release_build_checks_the_native_msvc_exe_and_keeps_provenance(self):
        (self.root / "scripts/release").mkdir(parents=True)
        for name in ("release-build.sh", "check-release-binaries.sh", "release/windows-build.sh",
                     "release/assets.py", "release/release_paths.py", "release/windows_pe.py"):
            shutil.copyfile(assets.ROOT / "scripts" / name, self.root / "scripts" / name)
        tools = {
            "uname": 'test "$*" = "-s" || exit 2; echo MINGW64_NT-10.0',
            "git": r'''case "$*" in
  'rev-parse HEAD') printf '%s\r\n' "$RELEASE_REVISION" ;;
  'status --porcelain --untracked-files=all') ;;
  *) exit 2 ;;
esac''',
            "rustc": r'''case "$*" in
  '--print host-tuple') printf '%s\r\n' "$MOCK_HOST" ;;
  '--print sysroot') printf '%s\r\n' "$MOCK_SYSROOT" ;;
  *) exit 2 ;;
esac''',
            "cargo": r'''case "$*" in
  'metadata --locked --no-deps --format-version 1') echo '{}' ;;
  "build --release --locked --target $MOCK_HOST --config target.$MOCK_HOST.rustflags=['-Ctarget-feature=+crt-static'] -p prefrontal-core-module --bin ck-prefrontal --config target/release-paths.toml")
    grep -F "remap-path-prefix=$MOCK_SYSROOT=/rust" target/release-paths.toml || exit 2
    case "$AWS_LC_SYS_CFLAGS" in *"$CARGO_HOME"*) ;; *) exit 2 ;; esac
    test "$CK_BUILD_GIT_SHA:$CK_BUILD_GIT_DIRTY:$CARGO_TARGET_DIR" = "$RELEASE_REVISION:false:target"
    ;;
  *) exit 2 ;;
esac''',
            "python": r'''if test "$1" = '-c'; then
  test "$(cat)" = '{}' || exit 2
  printf '0.1.0\r\n'
elif test "$2" = check-windows || test "$1" = scripts/release/release_paths.py; then
  exec "$PYTHON_FOR_TEST" "$@"
else
  test "$*" = "scripts/release/assets.py check-binary target/$MOCK_HOST/release/ck-prefrontal.exe 0.1.0 $RELEASE_REVISION" || exit 2
  echo 'checked packaged executable name and clean build stamp'
fi''',
        }
        for name, script in tools.items():
            self.write_fixture(f"bin/{name}", f"#!/bin/sh\n{script}\n")
            (self.root / "bin" / name).chmod(0o755)
        env = dict(os.environ, PATH=os.pathsep.join((str(self.root / "bin"), os.defpath)),
                   RELEASE_REVISION=REVISION, RELEASE_VERSION="", PYTHON_FOR_TEST=sys.executable,
                   MOCK_SYSROOT=str(self.root / "toolchain"), CARGO_HOME=str(self.root / "cargo-home"))
        for key in ("CARGO_ENCODED_RUSTFLAGS", "RUSTFLAGS"):
            env.pop(key, None)
        for host, target in zip(("x86_64-pc-windows-msvc", "aarch64-pc-windows-msvc"), WINDOWS_TARGETS):
            with self.subTest(host=host):
                self.source = self.root / "target" / host / "release"
                self.write_windows_build(target, windows_image(target))
                command = ["bash", str(self.root / "scripts/release-build.sh"), host]
                result = subprocess.run(command, capture_output=True, text=True, env=dict(env, MOCK_HOST=host))
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(f"prefrontal-build-slot.exe: {target} PE32+", result.stdout)
                self.assertIn("checked packaged executable name and clean build stamp", result.stdout)
                self.write_windows_build(target, windows_image(target, delay=("vcruntime140.dll",)))
                result = subprocess.run(command, capture_output=True, text=True, env=dict(env, MOCK_HOST=host))
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("vcruntime140.dll (delay import)", result.stderr)
                self.assertNotIn("checked packaged executable name", result.stdout)
                panic_path = f"{env['CARGO_HOME']}/registry/src/lib.rs"
                self.write_windows_build(target, windows_image(target, embedded=panic_path.encode()))
                result = subprocess.run(command, capture_output=True, text=True, env=dict(env, MOCK_HOST=host))
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn(f"names the build folder {env['CARGO_HOME']} in 1 places", result.stderr)
                self.assertIn("refusing a program that names folders of this computer", result.stderr)
                self.assertNotIn("checked packaged executable name", result.stdout)
        self.assertFalse((self.root / "scripts/release/__pycache__").exists())

    def test_release_build_keeps_checks_for_intel_cross_build(self):
        for name in ("release-build.sh", "check-release-binaries.sh", "release/windows-build.sh", "release/release_paths.py"):
            path = self.root / "scripts" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(assets.ROOT / "scripts" / name, path)
        tools = {
            "uname": "echo Darwin",
            "git": r'''case "$*" in
  'rev-parse HEAD') echo "$RELEASE_REVISION" ;;
  'status --porcelain --untracked-files=all') ;;
  *) exit 2 ;;
esac''',
            "rustc": r'''case "$*" in
  '--print host-tuple') echo aarch64-apple-darwin ;;
  '--print sysroot') echo "$MOCK_SYSROOT" ;;
  *) exit 2 ;;
esac''',
            "cargo": r'''test "$*" = 'build --release --locked --target x86_64-apple-darwin -p prefrontal-core-module --bin ck-prefrontal --config target/release-paths.toml' &&
  grep -Fx '[target.x86_64-apple-darwin]' target/release-paths.toml &&
  grep -F "remap-path-prefix=$MOCK_SYSROOT=/rust" target/release-paths.toml &&
  test "$CK_BUILD_GIT_SHA:$CK_BUILD_GIT_DIRTY:$CARGO_TARGET_DIR" = "$RELEASE_REVISION:false:target"
''',
            "python3": r'''case "$1" in
  scripts/release/release_paths.py) exec "$PYTHON_FOR_TEST" "$@" ;;
  scripts/release/assets.py)
    test "$*" = "scripts/release/assets.py check-binary $EXPECTED_BINARY $RELEASE_VERSION $RELEASE_REVISION" &&
      echo 'checked Intel program startup' ;;
  *) exit 2 ;;
esac''',
            "nm": 'test "$*" = "-a $EXPECTED_BINARY"',
        }
        for name, script in tools.items():
            self.write_fixture(f"bin/{name}", f"#!/bin/sh\n{script}\n")
            (self.root / "bin" / name).chmod(0o755)
        target = "x86_64-apple-darwin"
        binary = f"target/{target}/release/{BINARY}"
        self.write_fixture(binary, "program with no embedded build paths")
        env = dict(os.environ, PATH=os.pathsep.join((str(self.root / "bin"), os.defpath)),
                   RELEASE_REVISION=REVISION, RELEASE_VERSION=VERSION, PYTHON_FOR_TEST=sys.executable,
                   MOCK_SYSROOT=str(self.root / "toolchain"), CARGO_HOME=str(self.root / "cargo-home"), EXPECTED_BINARY=binary)
        for key in ("CARGO_ENCODED_RUSTFLAGS", "RUSTFLAGS"):
            env.pop(key, None)
        result = subprocess.run(["bash", str(self.root / "scripts/release-build.sh"), target],
                                capture_output=True, text=True, env=env)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("checked Intel program startup", result.stdout)
        self.assertIn(f"debug map: 0 entries in {binary}", result.stdout)

    def test_windows_build_preserves_the_active_cargo_flag_source(self):
        cargo = self.root / "cargo"
        cargo.write_text('''#!/bin/sh
printf '%s\n' "${CARGO_ENCODED_RUSTFLAGS-unset}" "${RUSTFLAGS-unset}" "$@"
''', encoding="utf-8")
        cargo.chmod(0o755)
        env = dict(os.environ, PATH=os.pathsep.join((str(self.root), os.defpath)))
        for key in ("CARGO_ENCODED_RUSTFLAGS", "RUSTFLAGS"):
            env.pop(key, None)
        target = "aarch64-pc-windows-msvc"
        flag = "-Ctarget-feature=+crt-static"
        for supplied, expected in (
            ({"CARGO_ENCODED_RUSTFLAGS": "-Clink-arg=a b\x1f-Cdebuginfo=1", "RUSTFLAGS": "ignored"},
             ["-Clink-arg=a b\x1f-Cdebuginfo=1\x1f" + flag, "ignored"]),
            ({"CARGO_ENCODED_RUSTFLAGS": ""}, [flag, "unset"]),
            ({"RUSTFLAGS": "-C debuginfo=1 -Ctarget-feature=-crt-static"},
             ["unset", "-C debuginfo=1 -Ctarget-feature=-crt-static " + flag]),
        ):
            with self.subTest(supplied=supplied):
                result = subprocess.run(
                    ["bash", "-ec", '. "$1"; build_windows_release "$2"', "bash",
                     str(assets.ROOT / "scripts/release/windows-build.sh"), target],
                    capture_output=True, text=True, env=dict(env, **supplied),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.split("\n")[:-1], expected + [
                    "build", "--release", "--locked", "--target", target, "-p", "prefrontal-core-module", "--bin", "ck-prefrontal",
                ])

    def check_glibc(self, versions):
        readelf = self.root / "readelf"
        readelf.write_text('''#!/bin/sh
test "$#" = 4 && test "$1 $2 $3" = '--wide --version-info --' || exit 2
cat "$4"
''', encoding="utf-8")
        readelf.chmod(0o755)
        for binary, output in versions.items():
            if output is not None:
                (self.root / binary).write_text(output, encoding="utf-8")
        path = os.pathsep.join((str(self.root), os.defpath))
        return subprocess.run(
            [sys.executable, str(Path(assets.__file__).resolve()), "check-glibc", *versions],
            cwd=self.root, env=dict(os.environ, PATH=path), capture_output=True, text=True,
        )

    def test_glibc_gate_accepts_2_28_and_ignores_version_definitions(self):
        result = self.check_glibc({BINARY: READELF_2_28})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"{BINARY}: requires GLIBC_2.28 (limit GLIBC_2.28)", result.stdout)

    def test_glibc_gate_rejects_a_weak_2_29_requirement(self):
        result = self.check_glibc({
            BINARY: READELF_2_28,
            "other-binary": """\
Version needs section '.gnu.version_r' contains 1 entry:
  0x0000: Version: 1  File: libc.so.6  Cnt: 1
  0x0010:   Name: GLIBC_2.29  Flags: WEAK  Version: 3
""",
        })
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("other-binary: requires GLIBC_2.29", result.stdout)
        self.assertIn("glibc requirement exceeds GLIBC_2.28: other-binary", result.stderr)

    def test_glibc_gate_fails_when_readelf_fails(self):
        result = self.check_glibc({BINARY: None})
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("returned non-zero exit status", result.stderr)

    def make_inventory(self):
        self.build_fixture()
        for target in TARGETS:
            if target in MACOS_TARGETS:
                self.write_app(target=target)
            elif target != "linux-x64":
                if target in WINDOWS_TARGETS:
                    self.write_windows_build(target, windows_image(target))
                self.pack(target)
            archive = self.built / f"{BINARY}-{target}.zip"
            if target not in MACOS_TARGETS:
                with ZipFile(archive) as zipped:
                    self.assertEqual(zipped.namelist(), [WINDOWS_BINARY if target in WINDOWS_TARGETS else BINARY, NOTICES])
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            archive.with_suffix(".zip.sha256").write_bytes(f"{digest}  {archive.name}\n".encode())

    def write_fixture(self, path, text):
        dest = self.root / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text, encoding="utf-8")

    def metadata_sources(self, *, floor="1.2.3"):
        self.write_fixture("crates/prefrontal-core-module/Cargo.toml",
                           f'[package.metadata.release]\nrequires_core = "{floor}"\n')
        crate = Path("crates/prefrontal-core-store")
        self.write_fixture(crate / "src/lib.rs", '''
        include_str!("../migrations/87_seed.sql");
        include_str!(
            "../migrations/102_live.sql"
        );
''')
        for name in ("87_seed.sql", "102_live.sql", "200_unreferenced.sql"):
            self.write_fixture(crate / "migrations" / name, "-- Fixture migration\n")
        self.write_fixture(crate / "src/payload_archive.rs",
                           'pub(crate) const ARCHIVE_FORMAT_VERSION: u32 = 5;\n')
        self.write_fixture(crate / "src/agent_identity_replica.rs",
                           'c.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA user_version=9;")?;\n')
        self.write_fixture(assets.PAGE_SOURCE, "# Guide\n\nIt does one thing.\n")
        self.write_fixture(assets.CAUSES_SOURCE, assets.causes_bytes().decode("utf-8"))

    def assemble(self, output, *, dry_run=False):
        assets.assemble(argparse.Namespace(directory=self.built, output=output, version=VERSION,
                                            dry_run=dry_run), root=self.root)

    def test_release_manifest_derives_floor_and_store_formats_from_source(self):
        self.assertEqual(assets.TARGETS, TARGETS)
        self.make_inventory()
        self.metadata_sources()
        release = self.root / "release"
        self.assemble(release)
        published = json.loads((release / "release-manifest.json").read_text())
        self.assertEqual(published, {
            "binaries": {BINARY: {"reports": VERSION}}, "requires_core": "1.2.3",
            "stores": {"store.db": 102, "archive.db": 5, "agent-registry-zero-import.sqlite": 9},
            "restore": {"how": "command", "after": ["entorhinal", "magic-context", "broca", "thalamus-harness"],
                        "copies": True},
        })
        expected = {f"{BINARY}-{target}.zip{suffix}" for target in TARGETS for suffix in ("", ".sha256")}
        page = release / assets.PAGE
        self.assertEqual({p.name for p in release.iterdir()},
                         expected | {assets.PAGE, f"{assets.PAGE}.sha256", assets.CAUSES,
                                     f"{assets.CAUSES}.sha256", "release-manifest.json"})
        self.assertEqual(page.read_bytes(), (self.root / assets.PAGE_SOURCE).read_bytes())
        self.assertEqual((release / f"{assets.PAGE}.sha256").read_bytes(), assets.checksum(page))
        for name in expected:
            self.assertEqual((release / name).read_bytes(), (self.built / name).read_bytes())

        with ZipFile(release / "ck-prefrontal-linux-x64.zip") as zipped:
            executable = Path(zipped.extract(BINARY, self.root / "unpacked"))
        executable.chmod(0o755)
        reported = subprocess.check_output([str(executable), "--version"], text=True)
        self.assertIn(published["binaries"][BINARY]["reports"], reported)
        listing = release / assets.CAUSES
        self.assertEqual(listing.read_bytes(), subprocess.check_output([str(executable), "--causes"]))
        self.assertEqual((release / f"{assets.CAUSES}.sha256").read_bytes(), assets.checksum(listing))

    def test_checkout_store_format_declarations_can_be_read(self):
        self.assertEqual(set(assets.store_formats(assets.ROOT)),
                         {"store.db", "archive.db", "agent-registry-zero-import.sqlite"})

    def test_release_refuses_an_unverified_or_malformed_core_floor(self):
        self.make_inventory()
        release = self.root / "release"
        for floor in ("unverified", "01.2.3", "1.2.3-alpha"):
            with self.subTest(floor=floor):
                self.metadata_sources(floor=floor)
                with self.assertRaisesRegex(ValueError, "declare a verified MAJOR.MINOR.PATCH"):
                    self.assemble(release)
                self.assertFalse(release.exists())
        self.metadata_sources(floor="unverified")
        self.assemble(release, dry_run=True)
        self.assertNotIn("requires_core", json.loads((release / "release-manifest.json").read_text()))

    def test_a_release_needs_a_public_core_that_is_new_enough(self):
        self.metadata_sources(floor="0.25.9")
        for tags, missing in (((), "none"), (("subc-core-v0.24.99", "subc-daemon-v0.99.0"), "0.24.99")):
            with self.subTest(tags=tags), self.assertRaisesRegex(ValueError, f"needs core 0.25.9.*one is {missing}$"):
                assets.check_floor(tags, root=self.root)
        assets.check_floor(("subc-core-v0.25.8", "subc-core-v0.25.10"), root=self.root)

    def test_assembly_refuses_an_empty_module_page(self):
        self.make_inventory()
        self.metadata_sources()
        self.write_fixture(assets.PAGE_SOURCE, "\n")
        with self.assertRaisesRegex(ValueError, "the module page is empty"):
            self.assemble(self.root / "release")

    def test_assembly_refuses_an_invalid_store_format(self):
        self.make_inventory()
        self.metadata_sources()
        self.write_fixture("crates/prefrontal-core-store/src/payload_archive.rs",
                           'pub(crate) const ARCHIVE_FORMAT_VERSION: u32 = 0;\n')
        with self.assertRaisesRegex(ValueError, "archive.db: invalid store format 0"):
            self.assemble(self.root / "release")

    def test_assembly_requires_platform_pairs_and_refuses_unexpected_assets(self):
        self.make_inventory()
        self.metadata_sources()
        for target in (*MACOS_TARGETS, "linux-arm64", *WINDOWS_TARGETS):
            with self.subTest(target=target):
                for suffix in (".zip", ".zip.sha256"):
                    (self.built / f"ck-prefrontal-{target}{suffix}").rename(
                        self.built / f"ck-prefrontal-unknown{suffix}")
                with self.assertRaisesRegex(ValueError, f"missing .*{target}.*unexpected .*unknown"):
                    self.assemble(self.root / "release")
                for suffix in (".zip", ".zip.sha256"):
                    (self.built / f"ck-prefrontal-unknown{suffix}").rename(
                        self.built / f"ck-prefrontal-{target}{suffix}")

    def test_assembly_rejects_a_checksummed_windows_zip_with_a_unix_member_name(self):
        self.make_inventory()
        self.metadata_sources()
        archive = self.write_member("windows-x64", BINARY, system=3, attributes=(stat.S_IFREG | 0o755) << 16)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        archive.with_suffix(".zip.sha256").write_bytes(f"{digest}  {archive.name}\n".encode())
        with self.assertRaisesRegex(ValueError, r"expected only a nonempty ck-prefrontal\.exe and THIRD-PARTY-NOTICES\.md at the ZIP root"):
            self.assemble(self.root / "release")

    def test_assembly_rejects_a_checksummed_macos_zip_without_the_app(self):
        self.make_inventory()
        self.metadata_sources()
        archive = self.write_member("darwin-x64", BINARY, system=3, attributes=(stat.S_IFREG | 0o755) << 16)
        archive.with_suffix(".zip.sha256").write_bytes(assets.checksum(archive))
        with self.assertRaisesRegex(ValueError, "expected only CortexKit.app with the files"):
            self.assemble(self.root / "release")

    def test_assembly_rejects_a_checksummed_windows_pe_with_a_delay_dependency(self):
        self.make_inventory()
        self.metadata_sources()
        archive = self.write_member("windows-arm64", WINDOWS_BINARY,
                                    data=windows_image("windows-arm64", delay=("CONCRT140.dll",)))
        archive.with_suffix(".zip.sha256").write_bytes(assets.checksum(archive))
        with self.assertRaisesRegex(ValueError, r"CONCRT140\.dll \(delay import\)"):
            self.assemble(self.root / "release")

    def test_assembly_refuses_a_corrupt_archive(self):
        self.make_inventory()
        self.metadata_sources()
        archive = self.built / "ck-prefrontal-linux-arm64.zip"
        archive.write_bytes(b"not the archived binary")
        with self.assertRaisesRegex(ValueError, re.escape(archive.name + ".sha256: checksum does not match")):
            self.assemble(self.root / "release")
