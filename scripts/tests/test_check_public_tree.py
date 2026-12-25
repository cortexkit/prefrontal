import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]
GATE = SCRIPTS / "check-public-tree.py"
POLICY = "scripts/check-public-tree"
IGNORE = "/reports/\n/plans/\n/.cortexkit/internal-docs/\n/.cortexkit/scripts/\n"


class PublicTreeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="public-tree-control-")
        self.addCleanup(temp.cleanup)
        self.repo = Path(temp.name)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        self.git("init", "-q", "--template=")
        self.git("config", "user.name", "Robin Example")
        self.git("config", "user.email", "robin@example.com")
        for suffix in ("hosts.json", "synthetic.json", "exceptions.json", "iana-tlds.txt"):
            self.put(POLICY + "." + suffix, (SCRIPTS / f"check-public-tree.{suffix}").read_bytes())
        self.put(".gitignore", IGNORE)
        self.commit()

    def git(self, *args, data=None):
        return subprocess.run(
            ["git", *args], cwd=self.repo, env=self.env, input=data, check=True, capture_output=True,
        ).stdout

    def put(self, path, data):
        dest = self.repo / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data.encode() if isinstance(data, str) else data)

    def commit(self):
        self.git("add", "-f", "-A")
        self.git("commit", "-qm", "Control snapshot")

    def gate(self, *args, error=None, hits=None, forbidden=(), files=None):
        result = subprocess.run(
            [sys.executable, str(GATE), *args], cwd=self.repo, env=self.env,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, int(bool(error or hits)), result.stdout + result.stderr)
        self.assertEqual(result.stderr, "")
        if error:
            self.assertEqual(result.stdout, f"{error} <snapshot>:1\n")
        elif hits:
            def location(hit):
                category_path, number = hit.rsplit(":", 1)
                return category_path, int(number)

            self.assertEqual(result.stdout.splitlines(), sorted(hits, key=location))
        else:
            self.assertRegex(result.stdout, r"\Apublic tree: [0-9]+ files checked\n\Z")
            if files is not None:
                self.assertEqual(result.stdout, f"public tree: {files} files checked\n")
        for value in forbidden:
            self.assertNotIn(value, result.stdout + result.stderr)

    def test_success_names_the_number_of_files_in_scope(self):
        # setUp commits the four policy files and .gitignore.
        self.gate(files=5)
        self.put("docs/a.md", "text\n")
        self.put("docs/b.md", "text\n")
        self.commit()
        self.gate(files=7)
        self.gate("--path", "docs", files=2)
        self.gate("--path", "absent", files=0)

    def test_folders_of_the_recording_machines_are_refused(self):
        home, scratch = "/motor" + "-home", "/private" + "/tmp/aft-w"
        self.put("accept", "motor-home/notes /motor" + "-homes/a /private/tmp/example /tmp/aft-w/a\n")
        self.put("reject.json", "\n".join([
            json.dumps({"cwd": home + "/tmp/work"}), json.dumps({"home": home}),
            json.dumps({"path": scratch + "/0000/a.db"}), (scratch + "/0000").replace("/", "\\/"),
        ]))
        self.put("record.v4", b"\x2f\x09\x00\xff" + home.encode() + b"/tmp\x00")
        self.commit()
        self.gate(hits=["checkout-path record.v4:1", *[f"checkout-path reject.json:{n}" for n in (1, 2, 3, 4)]])

    def test_lf_and_nul_delimited_paths_do_not_forge_diagnostics(self):
        secret = "bg_" + "badcafe0" + "85eb332d"
        path = "test-vectors/" + secret + "-capture\nname"
        self.put(path, secret + "\n")
        self.commit()
        self.gate(hits=["execution-id test-vectors/[redacted]:1"], forbidden=[secret])

    def test_content_only_context_redacts_a_value_in_the_filename(self):
        opaque = "invented" + "Opaque42"
        self.put(opaque + ".json", json.dumps({"account_id": opaque}))
        self.commit()
        self.gate(hits=["account-id [redacted]:1"], forbidden=[opaque])

    def test_home_and_checkout_paths_with_shell_json_and_uri_escaping(self):
        user = "invented" + "Home"
        self.put("accept", "/Users/example/project /home/example/work C:\\Users\\example\\project\n"
                 "/Users/example%2Fproject\n"
                 "/users/tester /users/another /fixture/home/.git ../home/home-only.md\n"
                 "/Users/tester /home/user /home/me /home/agent /home/fixture\n")
        self.put("reject", "\n".join([
            "/home/" + user + "/docs",
            json.dumps(r"C:\Users" + "\\" + user + r"\repo"),
            r"\/Users\/" + user + r"\/src",
            "%2FUsers%2F" + user + "%2Frepo",
            "/" + "srv" + "/build/" + "src" + "/repo",
            "file://" + "/Users/" + user + "/repo",
        ]))
        self.commit()
        self.gate(hits=["checkout-path reject:5", *[f"home-path reject:{n}" for n in (1, 2, 3, 4, 6)]],
                  forbidden=[user])

    def test_paths_can_be_matched_across_components_or_in_percent_encoding(self):
        secret = "invented" + "Home"
        self.put("Users/" + secret + "/readme", "")
        self.put("%2Fhome%2F" + secret + "%2Fnotes.md", "")
        self.put("nested/%2Fhome%2F" + secret + "%2Fnotes.md", "")
        self.commit()
        self.gate(hits=["home-path Users/[redacted]/readme:1", "home-path [redacted]:1",
                        "home-path nested/[redacted]:1"], forbidden=[secret])

    def test_ipv4_ipv6_reserved_addresses_and_versions(self):
        self.put("accept", "version=1.39.211 v0.4.7+abi.9 Cargo.toml main.rs\n"
                 '"1:2:3:4" "c::c2" attempt:item:stage:-1::' + '1:0\n'
                 'RFC 8785 §3.2.2.3; 256.2.3.4; 1.2.3.4.5; version = "1.2.3.4"\n'
                 'com.example.Bundle (1.0 - 250.0.0.3)\n' + " ".join((
            "127.0.0.42", "0.0.0.0", "192.0.2.7", "198.51.100.7", "203.0.113.7", "::1", "::", "2001:db8::9",
        )))
        raw = ["8." * 3 + "8", "2001:4860:" + ":1", "10." + "2.3.4", "fe80:" + ":51%eth0", "c:" + ":c2"]
        self.put("reject", "\n".join([*raw[:4], f'https://[{raw[4]}]:443/', f'address = "{raw[4]}"',
                                     f"HostName {raw[4]}", f"ssh root@[{raw[4]}]"]))
        self.commit()
        self.gate(hits=[f"ip reject:{i}" for i in range(1, 9)], forbidden=raw)

    def test_url_email_ssh_config_and_bare_host_rules(self):
        bot = json.loads((SCRIPTS / "check-public-tree.hosts.json").read_text())["emails"][0]
        self.put("accept", "\n".join([
            "Cargo.toml main.rs lib.sh config.yaml",
            "https://child.example.com/root https://example.net/ https://child.example.org/"
            " https://docs.invalid/ https://db.test/ https://a.localhost/x https://sample.example/",
            "https://crates.io/ https://[2001:db8::1]/",
            "robin@example.com robin@sub.example.com " + bot,
            "Host *.example.com localhost\nHostName=box.test\nssh robin@localhost",
            "icon@2x.png a@1.0.0 uses: actions/checkout@a37bf064309db94b8a7db09a37ae074ca68b64ab",
        ]))
        bad = "internal-runner" + ".net"
        evil = "localhost." + "misleading" + ".net"
        country = "internal-runner" + ".rs"
        self.put("reject", "\n".join([
            "ssh://root@" + evil + ":22/repo", "person@" + bad, "ssh person@" + bad,
            "HostName = " + bad, "Host independent" + "-alias", json.dumps(bad),
            "https://" + "forbidden-host" + "/path", "person@" + "github" + ".com",
            "person@internal-runner" + ".museum", "person@" + country, "https://" + country + "/path",
            "ssh person@" + country,
        ]))
        self.commit()
        self.gate(hits=[*[f"email reject:{i}" for i in (2, 8, 9, 10)],
                        *[f"host reject:{i}" for i in (1, 3, 4, 5, 6, 7, 11, 12)]],
                  forbidden=[bad, evil, country])

    def test_prose_and_comments_can_leak_hosts_but_code_paths_are_not_hosts(self):
        bad = "build.corp-internal" + ".net"
        self.put("Cargo.toml", "[profile.dev]\n")
        self.put("types.rs", "\n".join([
            "    host: bool,",
            "let path = foo.local; self.host = profile.dev;",
            'let filename = "tools.rs";',
            'let text = "not prose // profile.dev";',
            f"let timeout = 3; // Send jobs to {bad}.",
            f"/// Send jobs to {bad}.",
            'const OP_READ: &str = "page.read"; // The client retries route.open refusals.',
        ]))
        self.put("fields.json", '{"profile.dev": quota.account_ref, "foo.local": false, "op": "config.show"}')
        self.put("guide.md", "\n".join([
            f"Jobs run on {bad}.",
            "The files config.sh, guide.md and tools.rs are examples.",
            "In code, set `profile.dev`.",
            "```toml",
            "[profile.dev]",
            "```",
        ]))
        self.commit()
        self.gate(hits=["host guide.md:1", "host types.rs:5", "host types.rs:6"], forbidden=[bad])

    def test_locator_and_revision_prose_is_not_a_network_host(self):
        bad = "private" + "-runner.net"
        self.put("guide.md", "\n".join([
            "Host homes and a loopback test fixture",
            "Open issue://N or pr://N, or read `repo@commit:path`.",
            'The lockfile contains "package@file:local" and "member@workspace:members/project".',
            f"Host {bad}",
            f"Connect via ssh://robin@{bad}/project or `git@{bad}:repo`.",
        ]))
        self.commit()
        self.gate(hits=["host guide.md:4", "host guide.md:5"], forbidden=[bad])

    def test_cortexkit_urls_check_exact_repository_name(self):
        origin = "github" + ".com"
        org = "cortexkit/"
        self.put("accept", "https://" + origin + "/" + org + "commons.git\n" + "git@" + origin + ":" + org + "broca")
        name = "unreleased" + "-module"
        self.put("reject", "https://" + origin + ":443/" + org + name + ".git\n" + "git@" + origin + ":" + org + name
                 + "\nhttps:" + "//api." + origin + "/repos/" + org + name)
        self.commit()
        self.gate(hits=[f"private-repo reject:{line}" for line in (1, 2, 3)], forbidden=[name])

    def test_unmarked_random_ids_fail_but_short_marked_or_patterned_fixtures_pass(self):
        self.put("accept.txt", "\n".join([
            "ses_abc", "bg_" + "000000" + "a" * 10, "bg_dispatch_" + "000000" + "b" * 18,
            "ses_" + "Example" + "7" * 19, "toolu_" + "Example" + "7" * 17, "bg_" + "f" * 17,
            "agent_0123456789abcdef", "ct_01234567-89ab-4cde-8f01-23456789abcd",
            "agent_fedcba9876543210", "agent_" + "c" * 16, "agent_" + "a10b" * 4,
            "bg_" + "badcafe0" * 2, "bg_" + "deadbeef" * 2, "bg_dispatch_" + "b" * 24,
            "toolu_" + "0" * 24,
        ]))
        values = [
            "bg_" + "0000" + "a" * 12, "bg_dispatch_" + "ea8fe6b7d53d5d6ff1f229eb",
            "ses_" + "Invented" + "5" * 18, "run-sid-" + "Invented" + "7" * 14,
            "toolu_" + "m8T6GSZt0Jqa67rj3sSNvyG1", "sk_worker_" + "a" * 8 + "-" + "0" * 4 + "-4000-8000-" + "f" * 12,
            "agent_" + "47120287c700722b",
        ]
        self.put("reject.txt", "\n".join(values))
        self.commit()
        self.gate(hits=[f"execution-id reject.txt:{i}" for i in range(1, 8)], forbidden=values)

    def test_ids_checked_only_in_captured_data_but_deny_list_applies_to_source(self):
        value = "agent_" + "47120287c700722b"
        account = "invented" + "Opaque42"
        content = json.dumps({"agent_id": value, "account_id": account})
        captures = ["test-vectors/capture.json", "crates/x/fixtures/capture.rs",
                    "crates/x/examples/capture.rs", "tests/capture.sql"]
        for path in captures:
            self.put(path, content)
        self.put("tests/control.rs", f'const CAPTURE: &str = r#"{content}"#;')
        self.put("docs/guide.md", content)
        self.commit()
        self.gate(hits=[f"{category} {path}:1" for path in captures
                        for category in ("account-id", "execution-id")], forbidden=[account, value])
        self.put("deny.txt", account + "\n")
        self.gate("--path", "tests/control.rs", "--deny-list", "deny.txt",
                  hits=["deny-list tests/control.rs:1"], forbidden=[account])

    def test_opaque_account_fields_and_selectors(self):
        self.put("accept.txt", "\n".join([
            json.dumps({"account_ref": "acct-example-0001", "accountId": "ExampleAccount"}),
            json.dumps({"machine_fingerprint": "000000" + "7" * 26, "account_id": "tiny"}),
            'account_ref: self.account_ref.clone(); "account_ref":quota.account_ref',
            'account_ref: input_value; let account_id = "account-1"; account_ref: "oauth-account"',
            "oauth:provider:example",
        ]))
        fields = ("account_ref", "account_id", "accountId", "machine_fingerprint", "userId")
        self.put("reject.txt", "\n".join(
            [json.dumps({field: "invented" + "Opaque42"}) for field in fields]
            + ["oauth:provider:" + "unmarked", "acct-" + "unmarked",
               'account_ref: "' + 'inventedOpaque42' + '".into()',
               r'\"account_id\":\"' + 'inventedOpaque42' + r'\"'],
        ))
        self.commit()
        self.gate(hits=[f"account-id reject.txt:{i}" for i in range(1, 10)])

    def test_pem_header_requires_a_base64_body_line(self):
        header = "-----BEGIN " + "PRIVATE KEY-----"
        body = "QUJD" * 8 + "QUI="
        self.put("accept", f'"{header}\\n"\n{header}\nnot base64\n{header}\n')
        self.put("reject", f'{header}\r\n{body}\r\n-----END PRIVATE KEY-----\n'
                 f'private_key = "{header}\\n{body}\\n-----END PRIVATE KEY-----"')
        self.commit()
        self.gate(hits=["pem-key reject:1", "pem-key reject:4"], forbidden=[header, body])

    def test_credentials_detect_shapes_not_token_family_labels(self):
        self.put("accept", "PRIVATE KEY----- eyJ.sample.signature ghp_abc AKIA xoxb-abc sk-short")
        secret = {
            "jwt": "eyJ" + "a" * 10 + ".eyJ" + "b" * 10 + "." + "c" * 12,
            "github-token": "ghp_" + "a" * 36,
            "aws-key": "AKIA" + "7" * 16,
            "slack-token": "xoxb-" + "1" * 17,
            "api-token": "sk-" + "x" * 30,
        }
        self.put("reject", "\n".join(secret.values()))
        self.commit()
        self.gate(hits=[f"{cat} reject:{i}" for i, cat in enumerate(secret, 1)], forbidden=secret.values())

    def test_private_layout_and_symlink_chains(self):
        for path in (".cortexkit/WORKER.md", ".cortexkit/module.jsonc", ".agents/skills/public.md", "docs/public"):
            self.put(path, "public")
        for path in (".cortexkit/internal-docs/private.md", ".cortexkit/scripts/private.py", "reports/private.md", "plans/private.md"):
            self.put(path, "not public")
        (self.repo / "okay").symlink_to("docs/public")
        (self.repo / "not-okay").symlink_to(".cortexkit/internal-docs/private.md")
        (self.repo / "chain").symlink_to("not-okay")
        (self.repo / "escape").symlink_to("../outside")
        self.commit()
        self.gate(hits=[
            "private-layout .cortexkit/internal-docs/private.md:1", "private-layout .cortexkit/scripts/private.py:1",
            "private-layout reports/private.md:1", "private-layout plans/private.md:1",
            "private-link chain:1", "private-link escape:1", "private-link not-okay:1",
        ])

    def test_snapshot_ignore_not_worktree_or_local_excludes(self):
        self.put(".gitignore", IGNORE.replace("/.cortexkit/scripts/\n", ""))
        self.put(".git/info/exclude", IGNORE)
        self.git("add", "--", ".gitignore")
        self.gate()
        self.gate("--index", hits=["ignore-layout .gitignore:1"])

    def test_head_index_worktree_and_exception_blobs_disagree(self):
        pinned = "bg_" + "deadbeef" + "85eb332d"
        path = "fixtures/capture"
        self.put(path, pinned)
        record = {"path": path, "category": "execution-id", "reason": "Exact synthetic parser control",
                  "sha256": hashlib.sha256(pinned.encode()).hexdigest()}
        policy = POLICY + ".exceptions/slice.json"
        self.put(policy, json.dumps([record]))
        self.commit()
        self.put(path, pinned + "\n")
        self.put(policy, "[]")
        self.git("add", "--", policy, path)
        self.put(path, "benign")
        self.put(policy, "malformed worktree policy")
        self.gate()
        self.gate("--index", hits=["execution-id fixtures/capture:1"], forbidden=[pinned])

    def test_stale_exception_digest_and_missing_or_unused_entries(self):
        pinned = "bg_" + "deadbeef" + "85eb332d"
        self.put("changed.txt", pinned)
        self.put("unused.txt", "benign")
        self.put(POLICY + ".exceptions.json", json.dumps([
            {"path": path, "category": "execution-id", "reason": "Exact synthetic parser control",
             "sha256": hashlib.sha256(data.encode()).hexdigest()}
            for path, data in (("changed.txt", pinned + "\n"), ("missing.txt", pinned), ("unused.txt", "benign"))
        ]))
        self.commit()
        self.gate(hits=["execution-id changed.txt:1",
                        *[f"stale-exception {p}.txt:1" for p in ("changed", "missing", "unused")]])
        self.gate("--path", "other")

    def test_scope_is_path_component_based(self):
        secret = "bg_" + "badcafe0" + "85eb332d"
        self.put("narrow/hit.txt", secret)
        self.put("narrower/hit.txt", secret)
        self.commit()
        self.gate("--path", "narrow/", hits=["execution-id narrow/hit.txt:1"])
        self.gate("--path", "narrow/hit.txt", "--path", "narrower",
                  hits=["execution-id narrow/hit.txt:1", "execution-id narrower/hit.txt:1"])

    def test_deny_list_is_opt_in_and_redacts_literal(self):
        literal = "private" + "-alias"
        self.put(literal + "/fixture", literal.upper())
        self.commit()
        self.put("deny.txt", "# comment\n" + literal + "\n")
        self.gate()
        self.gate("--deny-list", "deny.txt", hits=["deny-list [redacted]/fixture:1"], forbidden=[literal, literal.upper()])

    def test_deny_list_exception_only_for_the_root_license(self):
        holder = "private" + "-holder"
        notice = f"MIT License\n\nCopyright (c) 2026 {holder}\n"
        self.put("LICENSE", notice)
        self.put(POLICY + ".exceptions.json", json.dumps([
            {"path": "LICENSE", "category": "deny-list", "reason": "The license names its copyright holder",
             "sha256": hashlib.sha256(notice.encode()).hexdigest()},
        ]))
        self.commit()
        self.put("deny.txt", holder + "\n")
        self.gate("--deny-list", "deny.txt", forbidden=[holder])
        self.put("docs/LICENSE", notice)
        self.put(POLICY + ".exceptions.json", json.dumps([
            {"path": "docs/LICENSE", "category": "deny-list", "reason": "Not the root license",
             "sha256": hashlib.sha256(notice.encode()).hexdigest()},
        ]))
        self.commit()
        self.gate("--deny-list", "deny.txt", error="exception-policy", forbidden=[holder])

    def test_unmerged_entry_aborts_without_printing_its_name(self):
        value = "bg_" + "badcafe0" * 2
        oid = self.git("hash-object", "-w", "--stdin", data=b"a staged conflict").strip().decode()
        self.git("update-index", "--index-info", data=f"100644 {oid} 1\t{value}\n".encode())
        self.gate()
        self.gate("--index", "--path", "other", error="unmerged-index", forbidden=[value])

    def test_missing_object_and_unsafe_policy_fail_closed(self):
        missing = "a" * len(self.git("rev-parse", "HEAD").strip())
        self.git("update-index", "--add", "--cacheinfo", f"100644,{missing},fixture")
        self.gate("--index", error="blob-read")
        self.put("outside", "[]")
        exceptions = self.repo / (POLICY + ".exceptions.json")
        exceptions.unlink()
        exceptions.symlink_to("../outside")
        self.git("add", "--", POLICY + ".exceptions.json")
        self.gate("--index", error="policy-read")

    def test_processors_that_share_a_large_tree_report_everything(self):
        address = ".".join(["203", "0", "114", "7"])
        for number in range(240):
            self.put(f"docs/{number:03}.txt", f"text\nThe server is {address}\n" if number % 40 == 7 else "text\n")
        excepted = self.repo / "docs/007.txt"
        self.put(POLICY + ".exceptions.json", json.dumps([
            {"path": "docs/007.txt", "category": "ip", "reason": "An address in one share of the files",
             "sha256": hashlib.sha256(excepted.read_bytes()).hexdigest()},
        ]))
        self.commit()
        self.gate(hits=[f"ip docs/{number:03}.txt:2" for number in range(47, 240, 40)], forbidden=[address])
        missing = "a" * len(self.git("rev-parse", "HEAD").strip())
        self.git("update-index", "--add", "--cacheinfo", f"100644,{missing},docs/120.txt")
        self.gate("--index", error="blob-read")


if __name__ == "__main__":
    unittest.main()
