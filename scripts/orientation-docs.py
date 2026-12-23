#!/usr/bin/env python3
"""Check orientation budgets and local links in tracked Markdown."""
from __future__ import annotations

import html
import posixpath
import re
import subprocess
import tempfile
import unittest
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parent.parent
ORIENTATION_DOCS = {
    "ARCHITECTURE.md": 8_192,
    "STRUCTURE.md": 4_096,
}
PATH_CANDIDATE = re.compile(
    r"(?<![A-Za-z0-9_@.-])"
    r"(?:\.config|\.cortexkit|\.github|\.opencode|assets|ci|crates|docs|packages|script|scripts|test-vectors|tests)"
    r"(?:/[A-Za-z0-9_.-]+)*/?"
)
DESTINATION = r'''(?:<([^<>\n]*)>|((?:\\[!"#$%&'()*+,\-./:;<=>?@\[\]\\^_`{|}~]|\([^()\s]*\)|[^\s()<>])+))'''
TITLE = r'''(?:\s+(?:"[^"\n]*"|'[^'\n]*'|\([^()\n]*\)))?'''
INLINE_LINK = re.compile(r"(?<!\\)\[(?:\\.|\[[^\[\]]*\]|[^\[\]\\])*]\(\s*" + DESTINATION + TITLE + r"\s*\)")
REFERENCE_LINK = re.compile(r"^ {0,3}\[(?!\^)[^\]\n]+]:[ \t]*(?:\n[ \t]*)?" + DESTINATION, re.M)
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
INLINE_CODE = re.compile(r"(?<!`)(`+)(?!`).*?(?<!`)\1(?!`)", re.S)
ATX_HEADING = re.compile(r"^ {0,3}#{1,6}(?:\s+|$)(.*?)(?:\s+#+\s*)?$")
SETEXT_UNDERLINE = re.compile(r"^ {0,3}(?:=+|-+)\s*$")
LINE_FRAGMENT = re.compile(r"L([1-9]\d*)(?:-L([1-9]\d*))?\Z")
PRIVATE_DOCS = ".cortexkit/internal-docs"
# These are shipped prompt templates, not documentation. Their Markdown link
# examples teach the agent syntax for messages, not links in this repository.
PROMPT_TEMPLATES = ("crates/prefrontal-core-module/personas/", "crates/prefrontal-core-module/role_base/")


def tracked_paths(root: Path) -> tuple[set[str], set[str]]:
    inventory = subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=root)
    files, directories = set(), {"."}
    for entry in inventory.split(b"\0")[:-1]:
        metadata, path = entry.split(b"\t", 1)
        mode, _, stage = metadata.split()
        if stage != b"0":
            raise ValueError("resolve unmerged index entries before checking documentation")
        name = path.decode("utf-8", errors="surrogateescape")
        if mode == b"160000":
            directories.add(name)
        else:
            files.add(name)
        directories.update(parent.as_posix() for parent in Path(name).parents)
    return files, directories


def without_blocks(text: str) -> str:
    """Keep line numbers while eliding comments and block code samples."""
    blank = lambda value: re.sub(r"[^\n]", " ", value)
    fence = ""
    lines = []
    for line in text.splitlines(keepends=True):
        marker = FENCE.match(line)
        if fence:
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = ""
            lines.append(blank(line))
        elif marker:
            fence = marker[1]
            lines.append(blank(line))
        elif line.startswith(("    ", "\t")) and (not lines or not lines[-1].strip()):
            lines.append(blank(line))
        else:
            lines.append(line)
    return re.sub(r"<!--.*?-->", lambda match: blank(match[0]), "".join(lines), flags=re.S)


class HtmlTargets(HTMLParser):
    def __init__(self, content: str):
        super().__init__()
        self.links: list[tuple[int, str]] = []
        self.anchors: set[str] = set()
        self.feed(content)
        self.close()

    def handle_starttag(self, tag, attrs):
        for name, value in attrs:
            if value is None:
                continue
            if name in ("href", "src"):
                self.links.append((self.getpos()[0], value))
            if name == "id" or (tag == "a" and name == "name"):
                self.anchors.add(value)


def markdown_links(text: str) -> list[tuple[int, str]]:
    prose = INLINE_CODE.sub(lambda match: re.sub(r"[^\n]", " ", match[0]), without_blocks(text))
    links = [
        (prose.count("\n", 0, match.start()) + 1, match[1] if match[1] is not None else match[2])
        for pattern in (INLINE_LINK, REFERENCE_LINK)
        for match in pattern.finditer(prose)
    ]
    return links + HtmlTargets(prose).links


def markdown_anchors(text: str) -> set[str]:
    prose = without_blocks(text)
    generated: set[str] = set()
    previous = ""
    for line in prose.splitlines():
        heading = ATX_HEADING.match(line)
        content = heading[1] if heading else previous if SETEXT_UNDERLINE.fullmatch(line) else ""
        if content:
            content = INLINE_LINK.sub(lambda match: match[0].split("](", 1)[0][1:], content)
            content = re.sub(r"<[^>]+>", "", content)
            slug = re.sub(r"[^\w -]", "", html.unescape(content).strip().lower()).replace(" ", "-")
            unique, occurrence = slug, 1
            while unique in generated:
                unique = f"{slug}-{occurrence}"
                occurrence += 1
            generated.add(unique)
        previous = line.strip() if not heading and not SETEXT_UNDERLINE.fullmatch(line) else ""
    return generated | HtmlTargets(prose).anchors


def local_reference(source: str, destination: str) -> tuple[str, str] | None:
    destination = re.sub(r"\\([!\"#$%&'()*+,\-./:;<=>?@\[\]\\^_`{|}~])", r"\1", html.unescape(destination))
    parsed = urlsplit(destination)
    if parsed.scheme or parsed.netloc:
        return None
    target = unquote(parsed.path)
    if not target:
        path = source
    elif target.startswith("/"):
        path = target.lstrip("/")
    else:
        path = posixpath.join(posixpath.dirname(source), target)
    return posixpath.normpath(path), unquote(parsed.fragment)


def is_vendored_markdown_source(path: str) -> bool:
    # Sample sets and test fixtures keep their producer's files byte for byte,
    # including links into the producer's own checkout.
    return path.startswith("test-vectors/") or "/tests/fixtures/" in f"/{path}"


def broken_links(root: Path, files: set[str], directories: set[str]) -> list[str]:
    texts = {}
    anchors = {}
    failures = []

    def text(path):
        if path not in texts:
            texts[path] = (root / path).read_text(encoding="utf-8")
        return texts[path]

    for source in sorted(files):
        if (not source.lower().endswith(".md") or source.startswith(PROMPT_TEMPLATES)
                or is_vendored_markdown_source(source)):
            continue
        for line, destination in markdown_links(text(source)):
            try:
                reference = local_reference(source, destination)
            except ValueError:
                failures.append(f"{source}:{line}: malformed link {destination}")
                continue
            if reference is None:
                continue
            path, fragment = reference
            reason = None
            if path == PRIVATE_DOCS or path.startswith(PRIVATE_DOCS + "/"):
                reason = "links to internal docs"
            elif path not in files and path not in directories:
                reason = "target is not tracked"
            elif fragment:
                if path in directories:
                    path = posixpath.normpath(posixpath.join(path, "README.md"))
                suffix = Path(path).suffix.lower()
                if path not in files:
                    reason = "directory has no tracked README for fragment"
                elif suffix in (".md", ".html", ".htm", ".svg"):
                    if path not in anchors:
                        anchors[path] = markdown_anchors(text(path)) if suffix == ".md" else HtmlTargets(text(path)).anchors
                    if fragment not in anchors[path]:
                        reason = "fragment does not exist"
                else:
                    match = LINE_FRAGMENT.fullmatch(fragment)
                    if not match or not 1 <= int(match[1]) <= int(match[2] or match[1]) <= len(text(path).splitlines()):
                        reason = "source line fragment does not exist"
            if reason:
                failures.append(f"{source}:{line}: {destination} ({reason})")
    return failures


class InjectedOrientationDocsTest(unittest.TestCase):
    def test_injected_orientation_byte_budgets(self) -> None:
        failures = []
        for relative, budget in ORIENTATION_DOCS.items():
            size = (ROOT / relative).stat().st_size
            if size > budget:
                failures.append(f"{relative}: {size} bytes exceeds {budget}")
        self.assertEqual(failures, [], "injected orientation documents must stay within their byte budgets")

    def test_injected_orientation_paths_exist(self) -> None:
        # These files are injected into every session; a stale path is a false
        # statement in every prompt.
        files, directories = tracked_paths(ROOT)
        missing = []
        for relative in ORIENTATION_DOCS:
            text = (ROOT / relative).read_text()
            for match in PATH_CANDIDATE.finditer(text):
                cited = match.group(0).rstrip("/")
                if cited not in files and cited not in directories:
                    missing.append(f"{relative}: {cited}")
        self.assertEqual(sorted(set(missing)), [], "repo-relative path citations must resolve")

    def test_tracked_markdown_links_resolve(self) -> None:
        files, directories = tracked_paths(ROOT)
        missing = broken_links(ROOT, files, directories)
        if missing:
            self.fail("\n".join(missing))

    def test_vendored_links_are_exempt_but_docs_are_checked(self) -> None:
        vendored = [
            "test-vectors/producer/subset/README.md",
            "crates/example/tests/fixtures/package/README.md",
            "crates/example/src/plan/tests/fixtures/persona/PROMPT.md",
        ]
        checked = [
            "docs/planted.md",
            "docs/test-vectors/README.md",
            "crates/example/tests/fixtures-guide/README.md",
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            files = [*vendored, *checked]
            for path in files:
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text("[example](missing.md)\n")
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "--", *files], cwd=root, check=True)
            self.assertEqual(broken_links(root, *tracked_paths(root)), [
                f"{path}:1: missing.md (target is not tracked)" for path in sorted(checked)
            ])

    def test_git_inventory_not_filesystem_controls_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "docs").mkdir()
            (root / "docs/page.md").write_text("# Intro\n# Intro\n<a id='explicit'></a>\n")
            (root / ".gitignore").write_text("ignored.md\n.cortexkit/\n")
            (root / "ignored.md").touch()
            (root / ".cortexkit/internal-docs").mkdir(parents=True)
            (root / ".cortexkit/internal-docs/notes.md").touch()
            templates = [prefix + "example/PERSONA.md" for prefix in PROMPT_TEMPLATES]
            for path in templates:
                (root / path).parent.mkdir(parents=True)
                (root / path).write_text("Example: [label](art_example)\n")
            (root / "README.md").write_text("""[directory](docs/)
[repeat heading](docs/page.md#intro-1)
[reference][page]
[page]: docs/page.md#intro "Title"
<a href='docs/page.md#explicit'>HTML anchor</a>
`.cortexkit/internal-docs/` is a code span, not a link.
`[example](not-a-link.md)`
```md
[example](not-a-link.md)
```
[missing fragment](docs/page.md#absent)
[ignored](ignored.md)
<img src='docs/../.cortexkit/internal-docs/notes.md' alt='internal'>
""")
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "--", ".gitignore", "README.md", "docs/page.md", *templates], cwd=root, check=True)
            self.assertEqual(broken_links(root, *tracked_paths(root)), [
                "README.md:11: docs/page.md#absent (fragment does not exist)",
                "README.md:12: ignored.md (target is not tracked)",
                "README.md:13: docs/../.cortexkit/internal-docs/notes.md (links to internal docs)",
            ])


if __name__ == "__main__":
    unittest.main(verbosity=2)
