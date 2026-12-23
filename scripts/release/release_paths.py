#!/usr/bin/env python3
"""Keep the build computer's folder names out of the released program.

Compilers store source paths in a program for its panic and assertion messages.
They would name the user and the folders of the computer that built it, and two
builds of one commit in different folders would differ.

    release_paths.py config <target>    print a Cargo configuration that renames them
    release_paths.py rustflags          print CARGO_ENCODED_RUSTFLAGS with the same renames
    release_paths.py cflags <target>    print AWS_LC_SYS_CFLAGS for a Windows target
    release_paths.py check <program>    refuse a program that still names one

Run it from the root of the checkout.
"""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


def short_path(path: str) -> str:
    """Return an existing path in the short names that Windows also gives long ones.

    They have at most eight characters and three more after a dot, hence "8.3 form":
    PROGRA~1 stands for Program Files.
    """
    if os.name != "nt":
        return path
    import ctypes

    size = ctypes.windll.kernel32.GetShortPathNameW(path, None, 0)
    if not size:
        return path
    buffer = ctypes.create_unicode_buffer(size)
    ctypes.windll.kernel32.GetShortPathNameW(path, buffer, size)
    return buffer.value or path


def cargo_home(environment: dict[str, str]) -> str:
    return environment.get("CARGO_HOME") or str(Path.home() / ".cargo")


def folders(root: str, sysroot: str, environment: dict[str, str]) -> dict[str, str]:
    """Return each build folder, as given and with links resolved, and its new name.

    The compiler's own folder appears in a program if its library sources are
    installed there. The output folder can be a link to another disk.
    """
    found = {}
    for folder, name in (
        (sysroot, "/rust"),
        (cargo_home(environment), "/cargo"),
        (root, "/prefrontal"),
        (os.path.join(root, "target"), "/prefrontal/target"),
    ):
        for path in (os.path.abspath(folder), os.path.realpath(folder)):
            found[path] = name
    return found


def remap_flags(renames: dict[str, str], short=short_path) -> list[str]:
    flags = {}
    for folder, name in renames.items():
        for path in (folder, short(folder)):
            # Compilers on Windows write either separator.
            flags[path] = name
            flags[path.replace("\\", "/")] = name
    # rustc uses the last prefix that matches, so a folder inside another one comes later.
    return [f"--remap-path-prefix={path}={flags[path]}" for path in sorted(flags, key=len)]


def zig_folders(environment: dict[str, str]) -> dict[str, str]:
    """Return the folder of the libraries that Zig links into a Linux program.

    Zig compiles them itself, so no flag renames it. The folder appears only in
    their debug information, which a release program must not have.
    """
    zig = shutil.which(environment.get("CARGO_ZIGBUILD_ZIG_PATH", "zig"))
    if zig is None:
        return {}
    settings = subprocess.run([zig, "env"], check=True, stdout=subprocess.PIPE, text=True).stdout
    # Older versions print JSON, newer ones Zig's own notation.
    folder = re.search(r'\blib_dir"?\s*[:=]\s*("[^"\n]*")', settings)
    if folder is None:
        raise SystemExit("release_paths.py: `zig env` names no lib_dir")
    # Zig 0.15 prints the folder relative to the current one.
    path = json.loads(folder.group(1))
    return {os.path.abspath(path): "/zig", os.path.realpath(path): "/zig"}


def config(target: str, flags: list[str]) -> str:
    # Cargo joins this list with the flags in .cargo/config.toml and in other
    # --config arguments. The RUSTFLAGS variable would replace all of them.
    return f"[target.{target}]\nrustflags = {json.dumps(flags, ensure_ascii=False)}\n"


def encoded_rustflags(flags: list[str], environment: dict[str, str]) -> str:
    """Return the flags that Cargo would take from the environment, followed by `flags`."""
    if "CARGO_ENCODED_RUSTFLAGS" in environment:
        active = [flag for flag in environment["CARGO_ENCODED_RUSTFLAGS"].split("\x1f") if flag]
    else:
        active = environment.get("RUSTFLAGS", "").split()
    return "\x1f".join(active + flags)


def cflags(target: str, environment: dict[str, str], short=short_path) -> str:
    """Return C compiler flags that rename Cargo's home in the sources of aws-lc-sys.

    The crate renames its own source paths everywhere except on Windows. There it
    passes 8.3 paths to the compiler, while files that those include appear under
    their long path. x64 uses Microsoft's compiler, where -d1trimfile cuts a
    prefix off. ARM64 uses clang-cl, which takes Clang's option.

    The flags must not go into CFLAGS: ring reads that variable too, and its ARM64
    build stops at -clang: options.
    """
    home = cargo_home(environment)
    paths = dict.fromkeys(
        path for folder in (os.path.abspath(home), os.path.realpath(home)) for path in (folder, short(folder))
    )
    # The crate splits the value at spaces.
    if any(" " in path for path in paths):
        raise SystemExit(f"release_paths.py: Cargo's home folder must not have a space in its name: {home}")
    if target.startswith("aarch64-"):
        flags = [f"-clang:-fmacro-prefix-map={path}=/cargo".replace("\\", "/") for path in paths]
    else:
        flags = [f"-d1trimfile:{path}" for path in paths]
    # The crate reads CFLAGS only while its own variable is unset.
    active = environment.get("AWS_LC_SYS_CFLAGS", environment.get("CFLAGS", ""))
    return " ".join(active.split() + flags)


def folder_pattern(folder: str, encoding: str, short=short_path) -> re.Pattern[bytes]:
    """Match any spelling of `folder` in lowercase bytes that use forward slashes.

    On Windows each part of a path can appear in its long or its 8.3 form.
    """

    def literal(text: str) -> bytes:
        return re.escape(text.encode(encoding).lower())

    parts = folder.replace("\\", "/").rstrip("/").split("/")
    choices = [literal(parts[0])]
    for end in range(2, len(parts) + 1):
        names = {parts[end - 1], short("/".join(parts[:end])).replace("\\", "/").rsplit("/", 1)[-1]}
        choices.append(b"(?:" + b"|".join(sorted(map(literal, names))) + b")")
    return re.compile((b"(?:" + literal("/") + b")+").join(choices))


def remaining(program: bytes, renames: dict[str, str], short=short_path) -> list[tuple[str, int, str]]:
    """Return each build folder that `program` names, how often, and the first such text."""
    normalized = program.lower().replace(b"\\", b"/")
    found = []
    for folder in renames:
        texts = []
        # Assertions of C code on Windows store their path in wide characters.
        for encoding in ("utf-8", "utf-16-le"):
            for match in folder_pattern(folder, encoding, short).finditer(normalized):
                text = program[match.start() : match.start() + 400].decode(encoding, "replace")
                texts.append(re.match("[ -~]*", text).group())
        if texts:
            found.append((folder, len(texts), texts[0]))
    return found


def main() -> int:
    arguments = sys.argv[1:]
    if [len(arguments), *arguments[:1]] not in ([2, "config"], [1, "rustflags"], [2, "cflags"], [2, "check"]):
        print(__doc__, file=sys.stderr)
        return 2
    # Windows would write its own line ends and character set.
    sys.stdout.reconfigure(encoding="utf-8", newline="\n")
    environment = dict(os.environ)
    if arguments[0] == "cflags":
        print(cflags(arguments[1], environment))
        return 0
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], check=True, stdout=subprocess.PIPE, text=True)
    renames = folders(os.getcwd(), sysroot.stdout.strip(), environment)
    flags = remap_flags(renames)
    if arguments[0] == "config":
        print(config(arguments[1], flags), end="")
        return 0
    if arguments[0] == "rustflags":
        print(encoded_rustflags(flags, environment))
        return 0
    if sys.platform == "linux":
        renames.update(zig_folders(environment))
    left = remaining(Path(arguments[1]).read_bytes(), renames)
    for folder, count, text in left:
        print(f"{arguments[1]} names the build folder {folder} in {count} places, first in: {text}", file=sys.stderr)
    if left:
        return 1
    print(f"build folders: none of {len(renames)} in {arguments[1]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
