#!/usr/bin/env python3
"""Check committed or staged files for sensitive paths, IDs and credentials."""

import argparse
from collections import defaultdict, deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import ipaddress
import json
import multiprocessing
import os
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import unquote, urlsplit


POLICY = "scripts/check-public-tree"
EXCEPTIONS = POLICY + ".exceptions"
REGULAR = {b"100644", b"100755"}
PATHS_PER_PROCESS = 100
OID = re.compile(rb"(?:[0-9a-f]{40}|[0-9a-f]{64})")
CARRIED = (".cortexkit/internal-docs", ".cortexkit/scripts")
PUBLIC_LAYOUT = (
    ".cortexkit/WORKER.md", ".cortexkit/module.jsonc", ".cortexkit/rules/control.md",
    ".agents/skills/control/SKILL.md", ".cortexkit/release-notes/control.md",
)


class GateError(Exception):
    """An error whose arguments are never printed."""


class Arguments(argparse.ArgumentParser):
    def error(self, message):
        raise GateError("arguments")


def decode(data):
    return data.decode("utf-8", errors="surrogateescape")


def git(*args, env=None, data=None, statuses=(0,)):
    if env is None:
        env = {**os.environ, "GIT_NO_REPLACE_OBJECTS": "1", "GIT_NO_LAZY_FETCH": "1"}
    result = subprocess.run(
        ["git", *args], env=env, input=data, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, check=False,
    )
    if result.returncode not in statuses:
        raise GateError("git-read")
    return result.stdout


@dataclass(frozen=True)
class Entry:
    mode: bytes
    oid: bytes


def safe_git_path(path):
    return all(part.lower() not in {"", ".", "..", ".git"} for part in path.split("/"))


def entries_at(index):
    if index:
        rows = git("ls-files", "--cached", "--stage", "--full-name", "-z", "--", ":/")
    else:
        rows = git("ls-tree", "-r", "--full-tree", "-z", "HEAD^{tree}")
    entries = {}
    records = rows.split(b"\0")
    if records.pop():
        raise GateError("git-entry")
    for record in records:
        metadata, raw_path = record.split(b"\t", 1)
        if index:
            mode, oid, stage = metadata.split()
            if stage != b"0":
                raise GateError("unmerged-index")
        else:
            mode, _, oid = metadata.split()
        path = decode(raw_path)
        if not safe_git_path(path) or path in entries or not OID.fullmatch(oid):
            raise GateError("git-entry")
        entries[path] = Entry(mode, oid)
    return entries


@contextmanager
def blob_reader():
    env = {**os.environ, "GIT_NO_REPLACE_OBJECTS": "1", "GIT_NO_LAZY_FETCH": "1"}
    with subprocess.Popen(
        ["git", "cat-file", "--batch"], env=env, stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    ) as process:
        stdin, stdout = process.stdin, process.stdout
        if stdin is None or stdout is None:
            raise GateError("blob-read")

        def read(entry):
            stdin.write(entry.oid + b"\n")
            stdin.flush()
            header = stdout.readline().split()
            if len(header) != 3 or header[:2] != [entry.oid, b"blob"]:
                raise GateError("blob-read")
            size = int(header[2])
            data = stdout.read(size)
            if len(data) != size or stdout.read(1) != b"\n":
                raise GateError("blob-read")
            return data

        yield read
        stdin.close()
        if process.wait():
            raise GateError("blob-read")


def under(path, prefix):
    return path == prefix or path.startswith(prefix + "/")


def cortexkit_public(path):
    return path == ".cortexkit/WORKER.md" or bool(
        re.fullmatch(r"\.cortexkit/[^/]+\.jsonc", path)
    ) or any(under(path, prefix) for prefix in (
        ".cortexkit/release-notes", ".cortexkit/rules",
    ))


def reports_or_plans(path):
    return under(path, "reports") or under(path, "plans")


def check_ignores(entries, read, selected):
    # Git must interpret the selected snapshot's ignore rules, not the checkout's
    # edits, .git/info/exclude or a maintainer's global excludes.
    probes = [root + suffix for root in CARRIED for suffix in ("/", "/control.md")]
    report_paths = [path for path in selected if reports_or_plans(path)]
    ignore_paths = {".gitignore", ".cortexkit/.gitignore"}
    for path in report_paths:
        parts = path.split("/")
        ignore_paths.update("/".join(parts[:i]) + "/.gitignore" for i in range(1, len(parts)))
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    with tempfile.TemporaryDirectory(prefix="public-tree-") as directory:
        git("-C", directory, "init", "-q", "--template=", env=env)
        for path in sorted(ignore_paths & entries.keys()):
            # Git does not follow a symlink when looking up an ignore file.
            entry = entries[path]
            if entry.mode in REGULAR:
                dest = Path(directory, path)
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(read(entry))
        paths = [*probes, *PUBLIC_LAYOUT, *report_paths]
        result = git(
            "-C", directory, "-c", f"core.excludesFile={os.devnull}",
            "check-ignore", "--no-index", "-z", "--stdin", env=env,
            data=b"\0".join(os.fsencode(path) for path in paths) + b"\0",
            statuses=(0, 1),
        )
    ignored = set(decode(result).split("\0"))
    if any(path not in ignored for path in probes) or ignored.intersection(PUBLIC_LAYOUT):
        yield "ignore-layout", ".gitignore", 1
    yield from (("private-layout", path, 1) for path in report_paths if path in ignored)


def private_link(path, links):
    # Walk components in order: collapsing '..' before following a tracked
    # directory symlink can give a different destination than Git would expose.
    def pieces(link):
        target = links[link]
        return [] if not target or target.startswith("/") or re.match(r"[A-Za-z]:", target) else target.split("/")

    initial = pieces(path)
    if not initial:
        return True
    pending = deque(initial)
    resolved = path.split("/")[:-1]
    hops = 1
    while pending:
        piece = pending.popleft()
        if piece in {"", "."}:
            continue
        if piece == "..":
            if not resolved:
                return True
            resolved.pop()
            continue
        if "\\" in piece or "\0" in piece or piece.lower() == ".git":
            return True
        candidate = "/".join([*resolved, piece])
        if reports_or_plans(candidate) or (
            candidate.startswith(".cortexkit/") and not cortexkit_public(candidate)
        ):
            return True
        if candidate in links:
            hops += 1
            target_pieces = pieces(candidate)
            if hops > 40 or not target_pieces:
                return True
            pending.extendleft(reversed(target_pieces))
        else:
            resolved.append(piece)
    target = "/".join(resolved)
    return target == ".cortexkit" or (under(path, ".cortexkit") and not cortexkit_public(target))


def read_policy(entries, read, path):
    if path not in entries or entries[path].mode not in REGULAR:
        raise GateError("policy-read")
    return read(entries[path])


def read_json(entries, read, path):
    return json.loads(read_policy(entries, read, path))


def exceptions_at(entries, read):
    exceptions = {}
    paths = [EXCEPTIONS + ".json"]
    paths.extend(sorted(path for path in entries if path.startswith(EXCEPTIONS + "/")))
    for path in paths:
        if not re.fullmatch(re.escape(EXCEPTIONS) + r"(?:/[\w-]+)?\.json", path):
            raise GateError("exception-policy")
        records = read_json(entries, read, path)
        if not isinstance(records, list):
            raise GateError("exception-policy")
        for record in records:
            if not isinstance(record, dict) or record.keys() != {"path", "category", "sha256", "reason"}:
                raise GateError("exception-policy")
            if not all(isinstance(value, str) for value in record.values()):
                raise GateError("exception-policy")
            if not safe_git_path(record["path"]) or not record["reason"].strip() or not re.fullmatch(
                r"[0-9a-f]{64}", record["sha256"],
            ):
                raise GateError("exception-policy")
            key = (record["path"], record["category"])
            if key in exceptions:
                raise GateError("exception-policy")
            exceptions[key] = record["sha256"]
    return exceptions


HOME = re.compile(
    r"(?:(?<![^\s\"'`=(:,;<>\[{])|(?<=file://))/(?:Users|home)/([^/%\\\s\"'`<>]+)"
    r"|\b[A-Za-z]:\\Users\\([^/%\\\s\"'`<>]+)"
)
CHECKOUT = re.compile(
    r"/(?:srv/build/(?:src|mirrors)|private/(?:checkout|worktrees))(?=/|$)"
    # Home and scratch folders of the machines that record test samples.
    r"|/(?:motor-home|private/tmp/aft-w)(?![\w-])", re.I,
)
ESCAPE = re.compile(r"\\(?:u00([0-9a-fA-F]{2})|x([0-9a-fA-F]{2})|([\\/]))")
IP4 = re.compile(r"(?<![\w.§])(?:[0-9]{1,3}\.){3}[0-9]{1,3}(?!\w|\.[\w.])")
IP6 = r"(?:[0-9A-Fa-f]{0,4}:){2,}[0-9A-Fa-f:.]*(?:%[\w.-]+)?"
IP6_LITERAL = re.compile(rf"\[{IP6}\]|{IP6}")
IP6_FIELD = re.compile(
    rf"(?<![\w-])(?:host(?:name)?|address|ip(?:v6)?(?:[_-]?addr(?:ess)?)?)[\"']?\s*[:=]\s*"
    rf"[\"']?(?P<ip>{IP6_LITERAL.pattern})(?![\w:.%-])",
    re.I,
)
IP4_NON_ADDRESS = re.compile(r"(?:§|\b(?:section|version)\b\s*[:=]?)\s*[\"']?$", re.I)
BUNDLE_VERSION = re.compile(r"\([0-9]+\.[0-9]+\s+-\s+$")
NETWORKS = tuple(map(ipaddress.ip_network, (
    "192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24", "2001:db8::/32",
)))
DNS_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
DNS_HOST = re.compile(rf"{DNS_LABEL}(?:\.{DNS_LABEL})*")
# Bare tokens need a shorter TLD list than email: operation names such as
# config.show and route.open also end in real TLDs.
BARE_HOST_TLDS = frozenset("ai app au biz ca ch cloud cn co com de dev edu eu fr gov info io jp me mil net nl org ru site tech uk us xyz".split())
URL = re.compile(r"\b[A-Za-z][A-Za-z0-9+.-]*://[^\s\"'`<>|\\]+")
# These application locators use the authority slot for an object name, not a server.
LOCAL_LOCATOR_SCHEMES = {"attachment", "callo", "historical", "issue", "legacy", "persona", "pr", "test"}
CONTACT = re.compile(rf"(?<![\w@.+-])[\w.+%=-]+@(?P<host>\[{IP6}\]|[\w.-]+)")
PINNED_PATH = re.compile(r"`[\w./-]+@[\w-]+:(?!/)[^\s`]+`")
LOCKFILE_LINK = re.compile(r'"(?P<package>[\w@./-]+)@(?:file|workspace):[^"\s]+"')
SSH_CONFIG = re.compile(r"^\s*(?:HostName|Host)(?:\s*=\s*|[ \t]+)([\w\s.:'\"*?%!,\[\]-]+?)(?:\s*#.*)?$", re.I)
SSH_HOST = re.compile(r"[^\s\"'`,;(){}]+")
SSH_COMMAND = re.compile(r"\b(?:ssh|scp|sftp|rsync)\s")
BARE_HOST = re.compile(rf"(?<![\w.@/-])(?:{DNS_LABEL}\.)+{DNS_LABEL}\.?(?![\w@-]|\.[\w-])")
QUOTED_HOST = re.compile(rf"(?P<quote>\\?[\"'])(?P<host>(?:{DNS_LABEL}\.)+{DNS_LABEL}\.?)"
                         r"(?P=quote)(?!\s*:)")
QUOTED_TEXT = r'''"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`(?:[^`\\]|\\.)*`'''
SLASH_COMMENT = re.compile(rf"{QUOTED_TEXT}|(?P<comment>//|/\*)")
HASH_COMMENT = re.compile(rf"{QUOTED_TEXT}|(?P<comment>(?<!\S)#)")
MARKDOWN_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)")
MARKDOWN_CODE = re.compile(r"(`+)(?!`)(.+?)\1(?!`)")
SLASH_COMMENT_SUFFIXES = {".c", ".cc", ".cpp", ".go", ".h", ".java", ".js", ".jsx", ".rs", ".swift", ".ts", ".tsx"}
HASH_COMMENT_SUFFIXES = {".bash", ".fish", ".py", ".sh", ".toml", ".yaml", ".yml", ".zsh"}
CORTEXKIT_REPO = re.compile(r"(?<![\w.-])github\.com[/:]cortexkit/([\w.-]+)", re.I)
GITHUB_REPO_PATH = {
    "github.com": re.compile(r"/cortexkit/([\w.-]+)", re.I),
    "api.github.com": re.compile(r"/repos/cortexkit/([\w.-]+)", re.I),
    "raw.githubusercontent.com": re.compile(r"/cortexkit/([\w.-]+)", re.I),
}
ACCOUNT_SELECTOR = re.compile(r"\boauth:[A-Za-z0-9_-]+:([A-Za-z0-9][A-Za-z0-9_.@-]*)")
ACCOUNT_REF = re.compile(r"\bacct-(?!example-[0-9]{4}(?![A-Za-z0-9-]))[A-Za-z0-9][A-Za-z0-9-]{7,}\b")
PEM_HEADER = re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----")
PEM_NEWLINE = r"(?:\r?\n|(?:\\r)?\\n)"
PEM_BODY = re.compile(
    rf"[ \t]*{PEM_NEWLINE}[ \t]*(?:[A-Za-z0-9+/]{{4}}){{4,}}"
    rf"(?:[A-Za-z0-9+/]{{2}}==|[A-Za-z0-9+/]{{3}}=)?[ \t]*(?={PEM_NEWLINE}|\r?$|[\"'`])"
)
SECRET = {
    "jwt": re.compile(r"(?<![\w-])eyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{8,}(?![\w-])"),
    "github-token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{30,})\b"),
    "aws-key": re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"),
    "slack-token": re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    "api-token": re.compile(r"\bsk-[A-Za-z0-9][A-Za-z0-9_-]{19,}\b"),
}
CONTENT_CATEGORIES = {
    "home-path", "checkout-path", "ip", "host", "email", "private-repo", "account-id",
    "execution-id", "deny-list", "pem-key", *SECRET,
}


def normalized(text):
    def replacement(match):
        code = match[1] or match[2]
        return chr(int(code, 16)) if code else match[3]

    # Handle nesting such as a URI inside a JSON string. Each changed pass
    # shortens the input, apart from UTF-8 replacement which unquote handles.
    for _ in range(4):
        decoded = ESCAPE.sub(replacement, unquote(text, errors="surrogateescape"))
        if decoded == text:
            break
        yield decoded
        text = decoded


def text_views(text):
    yield text
    if "%" in text or "\\" in text:
        yield from normalized(text)


def as_ip(text):
    try:
        return ipaddress.ip_address(text.split("%", 1)[0])
    except ValueError:
        return None


def allowed_ip(address):
    return address.is_loopback or address.is_unspecified or any(address in network for network in NETWORKS)


def domain(host):
    try:
        ascii_host = host.rstrip(".").encode("idna").decode("ascii").lower()
    except UnicodeError:
        return None
    if not ascii_host.rsplit(".", 1)[-1].isdigit() and DNS_HOST.fullmatch(ascii_host):
        return ascii_host
    return None


def reserved(host):
    return host in {"example.com", "example.net", "example.org", "localhost"} or host.endswith((
        ".example.com", ".example.net", ".example.org", ".example", ".invalid", ".test", ".localhost",
    ))


def read_tlds(entries, read):
    labels = read_policy(entries, read, POLICY + ".iana-tlds.txt").decode("ascii").splitlines()
    if not labels or not labels[0].startswith("#") or len(labels) < 2 or any(
        not re.fullmatch(DNS_LABEL, label) for label in labels[1:]
    ):
        raise GateError("host-policy")
    return {label.lower() for label in labels[1:]}


def prose_regions(lines, suffix):
    if suffix in {".md", ".markdown"}:
        fence = None
        for line in lines:
            marker = MARKDOWN_FENCE.match(line)
            if fence is not None:
                if marker and marker[1].startswith(fence) and not marker[2].strip():
                    fence = None
                yield ()
            elif marker:
                fence = marker[1]
                yield ()
            else:
                left = 0
                spans = []
                for inline in MARKDOWN_CODE.finditer(line):
                    spans.append((left, inline.start()))
                    left = inline.end()
                yield (*spans, (left, len(line)))
        return
    comment = SLASH_COMMENT if suffix in SLASH_COMMENT_SUFFIXES else (
        HASH_COMMENT if suffix in HASH_COMMENT_SUFFIXES else None
    )
    in_block = False
    for line in lines:
        if comment is None or (not in_block and "/" not in line and "#" not in line):
            yield ()
            continue
        start = 0
        spans = []
        while start < len(line):
            if in_block:
                end = line.find("*/", start)
                if end < 0:
                    spans.append((start, len(line)))
                    break
                spans.append((start, end))
                start = end + 2
                in_block = False
            else:
                marker = next((match for match in comment.finditer(line, start) if match["comment"]), None)
                if marker is None:
                    break
                start = marker.end()
                if marker["comment"] != "/*":
                    spans.append((start, len(line)))
                    break
                in_block = True
        yield spans


def compile_shapes(rules):
    shapes = []
    for rule in rules:
        alphabet, widths, marker = rule["alphabet"], rule["widths"], rule["marker"]
        fragment = {
            "hex": "[0-9A-Fa-f]", "alnum": "[0-9A-Za-z]", "uuid": None,
        }[alphabet]
        if marker != ("Example" if alphabet == "alnum" else "000000"):
            raise GateError("synthetic-policy")
        if not widths or any(type(width) is not int or not len(marker) <= width <= 128 for width in widths):
            raise GateError("synthetic-policy")
        if alphabet == "uuid":
            if widths != [36]:
                raise GateError("synthetic-policy")
            pattern = r"[0-9A-Fa-f]{8}(?:-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}"
        else:
            pattern = "|".join(f"{fragment}{{{width}}}" for width in widths)
        shapes.append((re.compile(pattern), marker, alphabet))
    if not shapes:
        raise GateError("synthetic-policy")
    return shapes


def patterned_id(body, alphabet):
    def patterned(value):
        if any(all(char == value[i % width] for i, char in enumerate(value))
               for width in range(1, min(8, len(value) // 2) + 1)):
            return True
        digits = "0123456789abcdef" if alphabet != "alnum" else "0123456789abcdefghijklmnopqrstuvwxyz"
        length = len(value)
        return any(value in (sequence * (length // len(sequence) + 2))
                   for sequence in (digits, digits[::-1]))

    value = body.lower().replace("-", "")
    if patterned(value):
        return True
    # UUID generators overwrite the version and variant nibbles, even when
    # the original fixture bytes form a simple sequence.
    return (alphabet == "uuid" and value[12] in "12345678" and value[16] in "89ab"
            and patterned(value[:12] + value[13:16] + value[17:]))


def unmarked_width(value, shapes):
    # Policy order breaks ties because a hex string also satisfies the broader
    # alphanumeric alphabet, but the two shapes use different markers.
    for width in (len(value), *(separator.start() for separator in reversed(list(re.finditer("-", value))))):
        for pattern, marker, alphabet in shapes:
            if pattern.fullmatch(value, 0, width):
                return 0 if value.startswith(marker) or patterned_id(value[:width], alphabet) else width
    return 0


class Rules:
    def __init__(self, hosts, synthetic, tlds, deny: list[str]):
        self.hosts = set(hosts["hosts"])
        self.emails = set(hosts["emails"])
        self.repositories = set(hosts["cortexkit_repositories"])
        self.tlds = tlds
        self.bare_tlds = BARE_HOST_TLDS - set(hosts["bare_file_suffixes"])
        self.literal_tlds = self.bare_tlds | {"local"}
        self.home_placeholders = set(synthetic["home_placeholders"])
        self.account_placeholders = set(synthetic["account_placeholders"])
        self.ids = {prefix: compile_shapes(shapes) for prefix, shapes in synthetic["prefixes"].items()}
        prefixes = "|".join(map(re.escape, sorted(self.ids, key=len, reverse=True)))
        self.id_token = re.compile(rf"(?<![A-Za-z0-9])(?P<prefix>{prefixes})(?P<body>[0-9A-Za-z]+(?:-[0-9A-Za-z]+)*)")
        fields = "|".join(map(re.escape, synthetic["account_fields"]))
        self.account_value = re.compile(
            rf"(?<!\w)(?:{fields})(?:\\?[\"'])?\s*[:=]\s*(?P<quote>\\?[\"'])"
            r"(?P<value>[\w.@-]{8,})(?P=quote)"
        )
        self.deny = re.compile(
            "|".join(rf"(?<![A-Za-z0-9]){re.escape(value)}(?![A-Za-z0-9])" for value in sorted(deny, key=len, reverse=True)),
            re.I,
        ) if deny else None

    def host_rejected(self, raw_host):
        address = as_ip(raw_host.strip("[]"))
        if address is not None:
            return "ip" if not allowed_ip(address) else None
        candidate = domain(raw_host)
        if candidate is not None and not (reserved(candidate) or candidate in self.hosts):
            return "host"
        return None

    def network_hits(self, text, prose):
        if "." in text:
            for match in IP4.finditer(text):
                if IP4_NON_ADDRESS.search(text, 0, match.start()):
                    continue
                if text[match.end():match.end() + 1] == ")" and BUNDLE_VERSION.search(text, 0, match.start()):
                    continue
                if (address := as_ip(match[0])) and not allowed_ip(address):
                    yield "ip", *match.span()
        if ":" in text:
            # An entire address line is unambiguous. Embedded literals need an
            # address field or one of the URL/SSH contexts below.
            stripped = text.strip()
            if IP6_LITERAL.fullmatch(stripped) and self.host_rejected(stripped) == "ip":
                start = len(text) - len(text.lstrip())
                yield "ip", start, start + len(stripped)
            for match in IP6_FIELD.finditer(text):
                if self.host_rejected(match["ip"]) == "ip":
                    yield "ip", *match.span("ip")
        explicit = []
        authorities = []
        if "://" in text:
            for match in URL.finditer(text):
                try:
                    literal = match[0].rstrip(".,;)}")
                    if "[" not in literal:
                        literal = literal.rstrip("]")
                    url = urlsplit(literal)
                    candidate = url.hostname
                except ValueError:
                    continue
                authority_start = literal.find("://") + 3
                authority_end = authority_start + len(url.netloc)
                authorities.append((match.start() + authority_start, match.start() + authority_end))
                explicit.append(match.span())
                if url.scheme in LOCAL_LOCATOR_SCHEMES and re.fullmatch(DNS_LABEL, url.netloc):
                    continue
                if candidate and (category := self.host_rejected(candidate)):
                    offset = literal.lower().rfind(candidate, authority_start, authority_end)
                    if offset >= 0:
                        yield category, match.start() + offset, match.start() + offset + len(candidate)
                    else:
                        yield category, *match.span()
                pattern = GITHUB_REPO_PATH.get(domain(candidate) or "") if candidate else None
                if pattern and (repo := pattern.match(url.path)):
                    if repo[1].rstrip(".").lower().removesuffix(".git") not in self.repositories:
                        start = match.start() + authority_end
                        yield "private-repo", start + repo.start(1), start + repo.end(1)
        if "@" in text:
            references = [*PINNED_PATH.finditer(text), *LOCKFILE_LINK.finditer(text)]
            for match in CONTACT.finditer(text):
                if any(left <= match.start() < right for left, right in authorities):
                    continue
                ssh = SSH_COMMAND.search(text, 0, match.start())
                if not ssh and not match[0].startswith("git@") and any(
                    ref.start() <= match.start() < ref.end() for ref in references
                ):
                    continue
                explicit.append(match.span())
                candidate = match["host"].rstrip(".")
                if (re.match(r":[^\s]", text[match.end():]) or candidate.startswith("[") or ssh):
                    if category := self.host_rejected(candidate):
                        yield category, match.start("host"), match.start("host") + len(candidate)
                elif address := domain(candidate):
                    if ("." in address and address.rsplit(".", 1)[-1] in self.tlds
                            and not reserved(address) and match[0].rstrip(".") not in self.emails):
                        yield "email", *match.span()
        if configured := SSH_CONFIG.match(text):
            hosts = list(SSH_HOST.finditer(text, *configured.span(1)))
            # A prose sentence starting with "Host" is not an SSH directive.
            # Keep checking config lines and prose with explicit hostname syntax.
            if (prose == ((0, len(text)),) and len(hosts) > 2
                    and all(re.fullmatch(r"[A-Za-z][A-Za-z-]*", match[0]) for match in hosts)):
                hosts = []
            for match in hosts:
                candidate = match[0].lstrip("!")
                if candidate == "*":
                    continue
                explicit.append(match.span())
                sample = candidate.removeprefix("*.").replace("*", "x").replace("?", "x")
                if category := self.host_rejected(sample):
                    yield category, *match.span()
        if "." in text:
            for match in QUOTED_HOST.finditer(text):
                candidate = match["host"]
                if (candidate.rstrip(".").lower().rsplit(".", 1)[-1] in self.literal_tlds
                        and self.host_rejected(candidate) == "host"):
                    yield "host", *match.span("host")
            for start, end in prose:
                for match in BARE_HOST.finditer(text, start, end):
                    if any(left < match.end() and match.start() < right for left, right in explicit):
                        continue
                    if (match[0].rstrip(".").lower().rsplit(".", 1)[-1] in self.bare_tlds
                            and self.host_rejected(match[0]) == "host"):
                        yield "host", *match.span()

    def matches(self, text, prose=(), next_line=""):
        if "/" in text or "\\" in text:
            for match in HOME.finditer(text):
                group = 1 if match[1] else 2
                if match[group] not in self.home_placeholders:
                    yield "home-path", *match.span(group)
            for match in CHECKOUT.finditer(text):
                yield "checkout-path", *match.span()
        yield from self.network_hits(text, prose)
        if "cortexkit/" in text.lower():
            for match in CORTEXKIT_REPO.finditer(text):
                if match[1].rstrip(".").lower().removesuffix(".git") not in self.repositories:
                    yield "private-repo", *match.span(1)
        if "_" in text or "run-sid-" in text:
            for match in self.id_token.finditer(text):
                # Filenames often add a dash-delimited description after an ID.
                if width := unmarked_width(match["body"], self.ids[match["prefix"]]):
                    yield "execution-id", match.start(), match.start("body") + width
        if ":" in text or "=" in text:
            for match in self.account_value.finditer(text):
                if match["value"] not in self.account_placeholders and not re.fullmatch(
                    r"(?:000000[0-9A-Fa-f-]+|Example[0-9A-Za-z]+|acct-example-[0-9]{4}|account-[0-9]+)",
                    match["value"],
                ):
                    yield "account-id", *match.span("value")
            for match in ACCOUNT_SELECTOR.finditer(text):
                if match[1].rstrip(".") != "example":
                    yield "account-id", *match.span(1)
        if "acct-" in text:
            for match in ACCOUNT_REF.finditer(text):
                yield "account-id", *match.span()
        if "PRIVATE KEY-----" in text:
            for header in PEM_HEADER.finditer(text):
                if PEM_BODY.match(text + "\n" + next_line, header.end()):
                    yield "pem-key", *header.span()
        for category, pattern in SECRET.items():
            for match in pattern.finditer(text):
                yield category, *match.span()
        if self.deny:
            for match in self.deny.finditer(text):
                yield "deny-list", *match.span()


def path_hits(path, rules, contextual_values=None):
    parts = path.split("/")
    redacted, categories = set(), set()
    for index, part in enumerate(parts):
        for view in text_views(part):
            if contextual_values and contextual_values.search(view):
                redacted.add(index)
    # A match can span components (a home or repository path) or include an
    # escaped slash within one component. Keep the original component index
    # when changing the spelling used for detection.
    views = [list(text_views(part)) for part in parts]
    for pass_number in range(max(map(len, views))):
        components = [variants[min(pass_number, len(variants) - 1)] for variants in views]
        text = "/" + "/".join(components)
        segments = []
        offset = 1
        for component in components:
            segments.append((offset, offset + len(component)))
            offset += len(component) + 1
        for category, start, end in rules.matches(text):
            categories.add(category)
            redacted.update(i for i, (a, b) in enumerate(segments) if a < end and start < b)
        for index, component in enumerate(components):
            # A decoded component can itself start an absolute path, even if
            # the enclosing Git path is relative to a different directory.
            if component.startswith("/"):
                for category, _, _ in rules.matches(component):
                    categories.add(category)
                    redacted.add(index)
    display = "/".join("[redacted]" if i in redacted else part for i, part in enumerate(parts))
    return display.encode("unicode_escape").decode("ascii"), categories


def captured_data(path):
    parts = path.lower().split("/")
    return (parts[0] == "test-vectors" or any(part in {"examples", "fixtures"} for part in parts[:-1])
            or Path(path).suffix.lower() in {".json", ".jsonl", ".txt", ".log", ".sql"})


def scan_files(paths, entries, read, rules, exceptions, links):
    """What the content and the names of these files show, to be merged with other files' results."""
    findings = set()
    used = set()
    contextual_values = set()
    displays = {}
    for path in paths:
        entry = entries[path]
        # Captures can contain IDs copied from live stores and logs; authored
        # code and prose use IDs as placeholders. Known private names still
        # fail the deny-list check anywhere, as do the other detector categories.
        check_ids = captured_data(path)
        display, categories = path_hits(path, rules)
        displays[path] = display
        for category in categories:
            if check_ids or category not in {"account-id", "execution-id"}:
                findings.add((category, path, 1))
        if under(path, ".cortexkit") and not cortexkit_public(path):
            findings.add(("private-layout", path, 1))
        if entry.mode == b"120000":
            if private_link(path, links):
                findings.add(("private-link", path, 1))
            data = links[path].encode("utf-8", errors="surrogateescape")
        elif entry.mode in REGULAR:
            data = read(entry)
        else:
            findings.add(("unscanned-entry", path, 1))
            continue
        digest = None
        text = decode(data)
        if data.startswith((b"\xff\xfe", b"\xfe\xff")):
            text = data.decode("utf-16", errors="replace")
        lines = text.split("\n")
        prose = prose_regions(lines, Path(path).suffix.lower())
        for line_no, (line, regions) in enumerate(zip(lines, prose), 1):
            next_line = lines[line_no] if line_no < len(lines) else ""
            for view in text_views(line):
                # Decoding an escape can shift source character offsets.
                view_regions = regions if view == line else ()
                for category, start, end in rules.matches(view, view_regions, next_line):
                    # An opaque account field or a single-label host may only
                    # match in context, so don't echo that value in any filename.
                    if category in {"account-id", "host", "home-path", "private-repo", "email", "ip"}:
                        contextual_values.add(view[start:end])
                    if not check_ids and category in {"account-id", "execution-id"}:
                        continue
                    key = (path, category)
                    if key in exceptions and entry.mode in REGULAR:
                        if digest is None:
                            digest = sha256(data).hexdigest()
                        if exceptions[key] == digest:
                            used.add(key)
                            continue
                    findings.add((category, path, line_no))
    return findings, used, contextual_values, displays


def scan_share(*share):
    # Each process needs its own `git cat-file`.
    paths, entries, rules, exceptions, links = share
    with blob_reader() as read:
        return scan_files(paths, entries, read, rules, exceptions, links)


def scan(entries, read, rules, exceptions, in_scope):
    selected = sorted(path for path in entries if in_scope(path))
    findings = set(check_ignores(entries, read, selected))
    links = {
        path: decode(read(entry)) for path, entry in entries.items() if entry.mode == b"120000"
    }
    # The whole tree takes one processor half a minute, and no file depends on
    # another, so the processors share a large tree.
    shares = min(os.cpu_count() or 1, len(selected) // PATHS_PER_PROCESS)
    if shares > 1 and "fork" in multiprocessing.get_all_start_methods():
        with ProcessPoolExecutor(shares, mp_context=multiprocessing.get_context("fork")) as pool:
            running = [
                pool.submit(scan_share, selected[first::shares], entries, rules, exceptions, links)
                for first in range(shares)
            ]
            results = [share.result() for share in running]
    else:
        results = [scan_files(selected, entries, read, rules, exceptions, links)]
    used = set()
    contextual_values = set()
    displays = {}
    for share_findings, share_used, share_values, share_displays in results:
        findings |= share_findings
        used |= share_used
        contextual_values |= share_values
        displays |= share_displays
    for path, category in exceptions.keys() - used:
        # Without the private deny list, a deny-list exception has nothing to
        # match, so it isn't stale; CI runs this public-only scan.
        if category == "deny-list" and rules.deny is None:
            continue
        if in_scope(path):
            findings.add(("stale-exception", path, 1))
    contextual = re.compile(
        r"(?<![A-Za-z0-9])(?:" + "|".join(map(re.escape, sorted(contextual_values))) + r")(?![A-Za-z0-9])",
        re.I,
    ) if contextual_values else None
    for path in {path for _, path, _ in findings}:
        displays[path] = path_hits(path, rules, contextual)[0]
    return sorted((category, displays[path], line) for category, path, line in findings)


def main():
    parser = Arguments(prog="check-public-tree.py", description=__doc__)
    parser.add_argument("--index", action="store_true", help="scan the staging area instead of HEAD")
    parser.add_argument("--path", action="append", default=[], help="limit findings to a tracked path or directory")
    parser.add_argument("--deny-list", type=Path, help="also reject the literals in this private file")
    try:
        args = parser.parse_args()
        prefixes = [prefix.rstrip("/").removeprefix("./") for prefix in args.path]
        if any(prefix != "." and not safe_git_path(prefix) for prefix in prefixes):
            raise GateError("arguments")
        deny = []
        if args.deny_list is not None:
            deny = [value for line in args.deny_list.read_text(encoding="utf-8").splitlines()
                    if (value := line.strip()) and not value.startswith("#")]
            if not deny:
                raise GateError("deny-list-read")
        entries = entries_at(args.index)
        with blob_reader() as read:
            rules = Rules(
                read_json(entries, read, POLICY + ".hosts.json"),
                read_json(entries, read, POLICY + ".synthetic.json"),
                read_tlds(entries, read),
                deny,
            )
            exceptions = exceptions_at(entries, read)
            # A deny-list value is never exempted, with one exception: the root
            # LICENSE must name its copyright holder, which the deny list also
            # holds to keep it out of everything else. The digest still binds it.
            if any(
                category not in CONTENT_CATEGORIES - {"deny-list"}
                and (path, category) != ("LICENSE", "deny-list")
                for path, category in exceptions
            ):
                raise GateError("exception-policy")
            def in_scope(path):
                return not prefixes or "." in prefixes or any(under(path, prefix) for prefix in prefixes)

            findings = scan(entries, read, rules, exceptions, in_scope)
    except GateError as error:
        # Only fixed categories, not Git output, configuration values or arguments.
        print(f"{error.args[0]} <snapshot>:1")
        return 1
    except (OSError, ValueError, KeyError, TypeError, AttributeError, re.error):
        print("snapshot-read <snapshot>:1")
        return 1
    for category, path, line in findings:
        print(f"{category} {path}:{line}")
    if findings:
        return 1
    print(f"public tree: {sum(map(in_scope, entries))} files checked")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
