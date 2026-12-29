"""Package and verify Prefrontal's installer assets on the release runners."""

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile, ZipInfo

if __package__:
    from . import windows_pe
else:
    # Release commands must not leave untracked files in a clean checkout.
    sys.dont_write_bytecode = True
    import windows_pe


BINARY = "ck-prefrontal"
NOTICES = "THIRD-PARTY-NOTICES.md"
# The user guide ships with every release, so the documentation site can publish
# the page that matches the installed version.
PAGE = "module-prefrontal.md"
PAGE_SOURCE = Path("docs/module/prefrontal.md")
CAUSES = "causes-prefrontal.json"
CAUSES_SOURCE = Path("test-vectors/causes-prefrontal-v1/causes.json")
WINDOWS_TARGETS = tuple(windows_pe.MACHINES)
MACOS_TARGETS = ("darwin-arm64", "darwin-x64")
MACOS_CPUS = {"darwin-arm64": 0x0100000C, "darwin-x64": 0x01000007}
# The shared macos-module-app step makes the macOS ZIP. This script packs the others.
PACK_TARGETS = ("linux-x64", "linux-arm64", *WINDOWS_TARGETS)
TARGETS = (*MACOS_TARGETS, *PACK_TARGETS)
# That step puts the program into an app, because macOS names an app, and not a
# plain program, in its permission windows.
APP = "CortexKit.app"
APP_PROGRAM = f"{APP}/Contents/MacOS/{BINARY}"
APP_NOTICES = f"{APP}/Contents/Resources/{NOTICES}"
APP_FILES = frozenset({
    APP_PROGRAM, APP_NOTICES, f"{APP}/Contents/Info.plist", f"{APP}/Contents/Resources/CortexKit.icns",
    f"{APP}/Contents/_CodeSignature/CodeResources",
})
# Apple's notarization ticket. A rehearsal without Apple's key has none.
APP_TICKET = f"{APP}/Contents/CodeResources"
APP_FOLDERS = frozenset(f"{folder}/" for name in APP_FILES for folder in PurePosixPath(name).parents if folder.name)
ROOT = Path(__file__).resolve().parents[2]
MODULE_MANIFEST = Path("crates/prefrontal-core-module/Cargo.toml")
STORE_CRATE = Path("crates/prefrontal-core-store")
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
GLIBC_FLOOR = (2, 28)
# Texts of two places that only the `test-support` feature compiles in, where a
# test makes the program fail on purpose. Both are in the loops that every program
# runs, so a program built with the feature contains them.
TEST_SEAMS = {
    b"injected recovery pass panic": Path("crates/prefrontal-core-module/src/manager_runtime.rs"),
    b"injected run-event wake batch panic": Path("crates/prefrontal-core-module/src/manager_runtime/cadence.rs"),
}


def archive_path(directory, target):
    if target not in TARGETS:
        raise ValueError(f"unsupported release target: {target}")
    return directory / f"{BINARY}-{target}.zip"


def pack(args):
    name = binary_name(args.target)
    source = args.source / name
    contents = check_windows(args) if args.target in WINDOWS_TARGETS else None
    notices = args.source / NOTICES
    if notices.is_symlink() or not notices.is_file() or not notices.stat().st_size:
        raise ValueError(f"{notices}: expected a nonempty regular file")
    args.directory.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive_path(args.directory, args.target), "x", ZIP_DEFLATED) as archive:
        if contents is None:
            archive.write(source, arcname=name)
        else:
            # Write the same bytes whose embedded helper passed inspection.
            archive.writestr(ZipInfo.from_file(source, name), contents, compress_type=ZIP_DEFLATED)
        archive.write(notices, arcname=NOTICES)


def binary_name(target):
    return f"{BINARY}.exe" if target in WINDOWS_TARGETS else BINARY


def checksum(archive):
    digest = hashlib.sha256()
    with archive.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {archive.name}\n".encode("ascii")


def archive_member(archive, target):
    """Check the layout of a release ZIP and return its program."""
    if target in MACOS_TARGETS:
        name, notices_name = APP_PROGRAM, APP_NOTICES
        members = app_members(archive)
    else:
        name, notices_name = binary_name(target), NOTICES
        entries = archive.infolist()
        members = {entry.orig_filename: entry for entry in entries}
        if len(entries) != 2 or members.keys() != {name, NOTICES} or not all(entry.file_size for entry in entries):
            raise ValueError(f"{archive.filename}: expected only a nonempty {name} and {NOTICES} at the ZIP root")
    notices = members[notices_name]
    if not regular_member(notices) or (notices.external_attr >> 16) & (stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH):
        raise ValueError(f"{archive.filename}: {notices_name} must be a regular non-executable file")
    member = members[name]
    mode = member.external_attr >> 16
    if target in WINDOWS_TARGETS:
        if not regular_member(member):
            raise ValueError(f"{archive.filename}: {name} must be a regular file")
    elif not stat.S_ISREG(mode) or not mode & stat.S_IXUSR:
        raise ValueError(f"{archive.filename}: {name} must be a regular executable")
    if target in MACOS_TARGETS:
        with archive.open(member) as program:
            check_macos_header(program.read(32), target, f"{archive.filename}:{name}")
    return member


def app_members(archive):
    """The files of the macOS app by name. Entries for its folders are left out."""
    files = [entry for entry in archive.infolist()
             if entry.orig_filename not in APP_FOLDERS or stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFDIR)]
    members = {entry.orig_filename: entry for entry in files}
    if len(files) != len(members) or members.keys() - {APP_TICKET} != APP_FILES:
        raise ValueError(f"{archive.filename}: expected only {APP} with the files {sorted(APP_FILES)}, "
                         f"found {sorted(entry.orig_filename for entry in files)}")
    for name, entry in members.items():
        if not entry.file_size or not regular_member(entry):
            raise ValueError(f"{archive.filename}: {name} must be a nonempty regular file")
    return members


def regular_member(member):
    # A DOS/Windows entry may have no Unix file type. Reject both special DOS
    # entries and types such as symlinks stored in the Unix mode.
    special = (stat.FILE_ATTRIBUTE_DIRECTORY | stat.FILE_ATTRIBUTE_DEVICE
               | stat.FILE_ATTRIBUTE_REPARSE_POINT | 0x08)  # 0x08: DOS volume label
    mode = member.external_attr >> 16
    dos_only = member.create_system == 0 and stat.S_IFMT(mode) == 0
    return not member.external_attr & special and (dos_only or stat.S_ISREG(mode))


def first_start(path):
    """Wait until macOS lets a new program start, which can take minutes, and say how long it took.

    The checks after it have their short limit, so a program that is slow itself still fails.
    """
    started = time.monotonic()
    subprocess.run([str(path), "--version"], check=True, stdout=subprocess.DEVNULL, timeout=300)
    print(f"first start: {time.monotonic() - started:.1f} s")


def probe(path, flag, *, raw=False):
    result = subprocess.check_output([str(path), flag], encoding=None if raw else "utf-8", timeout=15)
    return result if raw else result.strip()


def causes_bytes(root=ROOT):
    reviewed = (root / CAUSES_SOURCE).read_bytes()
    listing = json.loads(reviewed)
    if listing["schema"] != "cortexkit.causes/v1" or listing["owner"] != "prefrontal":
        raise ValueError(f"{CAUSES_SOURCE}: expected the Prefrontal cause list")
    codes = [cause["code"] for cause in listing["causes"]]
    if not codes or sorted(set(codes)) != codes:
        raise ValueError(f"{CAUSES_SOURCE}: expected nonempty, sorted, unique cause codes")
    return reviewed


def check_glibc(args):
    floor = ".".join(map(str, GLIBC_FLOOR))
    incompatible = []
    for binary in args.binaries:
        version_info = subprocess.check_output(
            ["readelf", "--wide", "--version-info", "--", str(binary)],
            env=dict(os.environ, LC_ALL="C"), text=True,
        )
        # Version definitions are exports, not requirements, and have Flags first.
        versions = re.findall(r"^\s*0x[0-9a-f]+:\s+Name: GLIBC_([0-9]+(?:\.[0-9]+)+)\s+Flags:", version_info, re.M)
        required = max((tuple(map(int, version.split("."))) for version in versions), default=None)
        if required is None:
            print(f"{binary}: no GLIBC version requirements")
            continue
        version = ".".join(map(str, required))
        print(f"{binary}: requires GLIBC_{version} (limit GLIBC_{floor})")
        if required > GLIBC_FLOOR:
            incompatible.append(str(binary))
    if incompatible:
        raise ValueError(f"glibc requirement exceeds GLIBC_{floor}: {', '.join(incompatible)}")


def check_macos_header(header, target, label):
    # Both targets use the little-endian 64-bit header for a single-architecture executable.
    if len(header) != 32 or header[:4] != b"\xcf\xfa\xed\xfe" or int.from_bytes(header[12:16], "little") != 2:
        raise ValueError(f"{label}: expected a thin 64-bit Mach-O executable")
    cpu = int.from_bytes(header[4:8], "little")
    if cpu != MACOS_CPUS[target]:
        raise ValueError(f"{label}: Mach-O CPU type {cpu:#010x} does not match {target} ({MACOS_CPUS[target]:#010x})")


def check_macos_links(executable):
    listing = subprocess.check_output(["otool", "-L", str(executable)], text=True).splitlines()
    if not listing or listing[0] != f"{executable}:":
        raise ValueError(f"{executable}: unexpected otool output")
    for line in listing[1:]:
        library, separator, _ = line.strip().rpartition(" (compatibility version ")
        if not separator:
            raise ValueError(f"{executable}: unexpected otool dependency: {line!r}")
        if not library.startswith(("/usr/lib/", "/System/Library/")) or ".." in PurePosixPath(library).parts:
            raise ValueError(f"{executable}: links a non-system library: {library}")


def check_macos_helper(executable, target, build_dir):
    # Matching the whole helper avoids mistaking other Mach-O headers in the program's data for it.
    helpers = list(build_dir.glob("build/prefrontal-ground/*/out/prefrontal-build-slot"))
    if len(helpers) != 1 or not helpers[0].is_file():
        raise ValueError(f"{build_dir}: expected exactly one embedded prefrontal-build-slot build output")
    helper = helpers[0]
    contents = helper.read_bytes()
    check_macos_header(contents[:32], target, helper)
    if contents not in executable.read_bytes():
        raise ValueError(f"{executable}: does not contain the bytes of {helper}")
    check_macos_links(helper)


def check_windows(args):
    main = args.source / binary_name(args.target)
    # prefrontal-ground embeds the helper. prefrontal-base and prefrontal-core-module
    # run the same build script, but their copies don't reach the executable.
    helpers = list(args.source.glob("build/prefrontal-ground/*/out/prefrontal-build-slot.exe"))
    if len(helpers) != 1 or not helpers[0].is_file():
        raise ValueError(f"{args.source}: expected exactly one embedded prefrontal-build-slot.exe build output")
    helper = helpers[0]
    helper_bytes = helper.read_bytes()
    main_bytes = main.read_bytes()
    image = windows_pe.check(main_bytes, args.target, main)
    windows_pe.check(helper_bytes, args.target, helper)
    if not image.embeds(helper_bytes):
        raise ValueError(f"{main}: does not contain the bytes of {helper}")
    return main_bytes


def check_test_seams(contents, label):
    """Refuse a program that a test could make behave differently."""
    found = [text.decode() for text in TEST_SEAMS if text in contents]
    if found:
        raise ValueError(f"{label}: contains code that only test builds may have ({', '.join(found)}). "
                         "Build it without the test-support feature")


def check_binary(executable, version, revision, *, label=None):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")
    label = label or executable
    executable = executable.resolve(strict=True)
    check_test_seams(executable.read_bytes(), label)
    expected = f"{BINARY} {version} {revision}"
    if sys.platform == "darwin":
        first_start(executable)
    reported = probe(executable, "--version")
    if reported != expected:
        raise ValueError(f"{label}: unexpected --version: {reported!r}, expected {expected}")
    manifest = json.loads(probe(executable, "--manifest"))
    if manifest["module_id"] != "prefrontal" or manifest["module_version"] != version:
        raise ValueError(f"{label}: --manifest must declare prefrontal {version}")
    stamped = manifest.get("provenance", {}).get("build_git_sha")
    if stamped != revision:
        raise ValueError(f"{label}: --manifest provenance reports {stamped!r}, expected {revision}")
    reported_causes = probe(executable, "--causes", raw=True)
    if reported_causes != causes_bytes():
        raise ValueError(f"{label}: --causes does not match the reviewed release list")
    print(f"{label}: {reported}")


def verify_target(args):
    path = archive_path(args.directory, args.target)
    # macOS can take minutes to let a new program in $TMPDIR start, but not in /tmp.
    folder = "/tmp" if sys.platform == "darwin" else None
    with tempfile.TemporaryDirectory(dir=folder) as scratch, ZipFile(path) as archive:
        member = archive_member(archive, args.target)
        # The signature covers the whole app and is broken on the program alone, which macOS can then kill.
        members = app_members(archive).values() if args.target in MACOS_TARGETS else [member]
        for entry in members:
            unpacked = Path(scratch) / entry.filename
            unpacked.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(entry) as source, unpacked.open("xb") as destination:
                shutil.copyfileobj(source, destination)
        executable = Path(scratch) / member.filename
        if args.target in WINDOWS_TARGETS:
            windows_pe.check(executable.read_bytes(), args.target, f"{path}:{member.filename}")
        else:
            executable.chmod(0o755)
        if args.target in MACOS_TARGETS:
            check_macos_links(executable)
            if args.build_dir is not None:
                check_macos_helper(executable, args.target, args.build_dir)
        check_binary(executable, args.version, args.revision, label=path)
    path.with_suffix(".zip.sha256").write_bytes(checksum(path))


def one_match(pattern, source):
    matches = re.findall(pattern, source.read_text(encoding="utf-8"), re.M)
    if len(matches) != 1:
        raise ValueError(f"{source.name}: expected exactly one matching release metadata declaration")
    return matches[0]


def core_floor(root, *, dry_run=False):
    floor = one_match(r'^requires_core = "([^"\n]+)"$', root / MODULE_MANIFEST)
    if floor == "unverified" and dry_run:
        return None
    if not re.fullmatch(TRIPLET, floor):
        raise ValueError("package.metadata.release.requires_core must declare a verified MAJOR.MINOR.PATCH core floor")
    return floor


def check_floor(released_tags, *, root=ROOT):
    """Refuse a release that nobody could install, because no public core is new enough."""
    floor = core_floor(root)
    as_numbers = lambda version: tuple(map(int, version.split(".")))
    public = [match[1] for match in (re.fullmatch(f"subc-core-v({TRIPLET})", tag) for tag in released_tags) if match]
    newest = max(public, key=as_numbers, default=None)
    if newest is None or as_numbers(newest) < as_numbers(floor):
        raise ValueError(f"this version needs core {floor}, and the newest public one is {newest or 'none'}")
    print(f"core {newest} is public, and this version needs {floor}")


def store_formats(root):
    crate = root / STORE_CRATE
    migrations = set()
    for source in (crate / "src").rglob("*.rs"):
        # A leftover SQL file is not a migration unless the store crate includes it.
        for path, number in re.findall(r'include_str!\(\s*"([^"\n]*/migrations/([0-9]+)_[^"\n]+\.sql)"\s*,?\s*\)',
                                       source.read_text(encoding="utf-8")):
            migration = (source.parent / path).resolve(strict=True)
            if migration.parent == (crate / "migrations").resolve():
                migrations.add(int(number))
    if not migrations:
        raise ValueError("store.db has no referenced numbered migrations")

    # The live store checks each namespace separately. The release format uses
    # the highest SQL migration number across those namespaces. The two other
    # files have their own PRAGMA user_version, independent of the live store.
    stores = {
        "store.db": max(migrations),
        "archive.db": int(one_match(r'^pub\(crate\) const ARCHIVE_FORMAT_VERSION: u32 = ([0-9]+);$',
                                    crate / "src/payload_archive.rs")),
        "agent-registry-zero-import.sqlite": int(one_match(r"PRAGMA user_version\s*=\s*([0-9]+);",
                                                          crate / "src/agent_identity_replica.rs")),
    }
    for name, version in stores.items():
        if not 1 <= version <= 2_147_483_647:
            raise ValueError(f"{name}: invalid store format {version}")
    return stores


def assemble(args, *, root=ROOT):
    floor = core_floor(root, dry_run=args.dry_run)
    causes = causes_bytes(root)
    # ck setup looks for reports in --version, not in --manifest.
    manifest = {
        "binaries": {BINARY: {"reports": args.version}},
        "stores": store_formats(root),
        "restore": {
            "how": "command",
            "after": ["entorhinal", "magic-context", "broca", "thalamus-harness"],
            "copies": True,
        },
    }
    if floor is not None:
        manifest["requires_core"] = floor

    archives = [archive_path(args.directory, target) for target in TARGETS]
    files = {path.name for path in archives} | {f"{path.name}.sha256" for path in archives}
    actual = {path.name for path in args.directory.iterdir()}
    if actual != files:
        raise ValueError(f"wrong asset inventory: missing {sorted(files - actual)}; unexpected {sorted(actual - files)}")
    for target, path in zip(TARGETS, archives):
        sidecar = path.with_suffix(".zip.sha256")
        if sidecar.read_bytes() != checksum(path):
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
        with ZipFile(path) as archive:
            member = archive_member(archive, target)
            if target in WINDOWS_TARGETS:
                # The archive layout above rejects additional entries, including DLLs.
                windows_pe.check(archive.read(member), target, f"{path}:{member.filename}")
            elif archive.testzip() is not None:
                raise ValueError(f"{path}: ZIP integrity check failed")

    args.output.mkdir(parents=True)
    for name in sorted(files):
        shutil.copyfile(args.directory / name, args.output / name)
    page = args.output / PAGE
    shutil.copyfile(root / PAGE_SOURCE, page)
    if not page.read_text(encoding="utf-8").strip():
        raise ValueError(f"{PAGE_SOURCE}: the module page is empty")
    page.with_name(f"{PAGE}.sha256").write_bytes(checksum(page))
    listing = args.output / CAUSES
    listing.write_bytes(causes)
    listing.with_name(f"{CAUSES}.sha256").write_bytes(checksum(listing))
    (args.output / "release-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {len(archives)} ZIPs and sidecars; prepared {len(list(args.output.iterdir()))} files in {args.output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    packaging = commands.add_parser("pack")
    packaging.add_argument("source", type=Path)
    packaging.add_argument("directory", type=Path)
    packaging.add_argument("target", choices=PACK_TARGETS)
    binary_check = commands.add_parser("check-binary")
    binary_check.add_argument("executable", type=Path)
    binary_check.add_argument("version")
    binary_check.add_argument("revision")
    glibc_check = commands.add_parser("check-glibc")
    glibc_check.add_argument("binaries", type=Path, nargs="+")
    windows_check = commands.add_parser("check-windows")
    windows_check.add_argument("target", choices=WINDOWS_TARGETS)
    windows_check.add_argument("source", type=Path)
    verification = commands.add_parser("verify-target")
    verification.add_argument("directory", type=Path)
    verification.add_argument("target", choices=TARGETS)
    verification.add_argument("version")
    verification.add_argument("revision")
    verification.add_argument("--build-dir", type=Path, help="also verify the macOS helper embedded from this build")
    assembly = commands.add_parser("assemble")
    assembly.add_argument("directory", type=Path)
    assembly.add_argument("output", type=Path)
    assembly.add_argument("version")
    assembly.add_argument("--dry-run", action="store_true", help="allow an unverified core floor for a rehearsal")
    commands.add_parser("check-floor", help="read the tags of the public core releases from standard input")
    args = parser.parse_args()
    try:
        if args.command == "pack":
            pack(args)
        elif args.command == "check-binary":
            check_binary(args.executable, args.version, args.revision)
        elif args.command == "check-glibc":
            check_glibc(args)
        elif args.command == "check-windows":
            check_windows(args)
        elif args.command == "verify-target":
            verify_target(args)
        elif args.command == "assemble":
            assemble(args)
        elif args.command == "check-floor":
            check_floor(sys.stdin.read().split())
    except (AttributeError, BadZipFile, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
