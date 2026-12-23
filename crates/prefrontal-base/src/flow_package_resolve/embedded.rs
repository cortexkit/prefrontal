//! First-party registry packages travel with the binary, without a source checkout
//! or a writable extraction directory on the production machine.

pub(super) struct Package {
    pub id: &'static str,
    pub version: u64,
    pub script: &'static str,
    pub manifest: &'static str,
}

macro_rules! package {
    ($id:literal, $version:literal) => {
        package!($id, $version, "script.js")
    };
    ($id:literal, $version:literal, $script:literal) => {
        Package {
            id: $id,
            version: $version,
            script: include_str!(concat!(
                "../../../prefrontal-core-module/flows/",
                $id,
                "/",
                $version,
                "/",
                $script
            )),
            manifest: include_str!(concat!(
                "../../../prefrontal-core-module/flows/",
                $id,
                "/",
                $version,
                "/manifest.json"
            )),
        }
    };
}

// Ship first-party assets in the binary without a runtime download. watch-file 3,
// watch-git 3, watch-github 4 and remind-at 3 are exact copies from CortexKit/basal
// commit 5860622a12997e9be1d2ab3265ae40014e35c0f2 under templates/<id>/; watch-file
// 4, watch-git 4, watch-github 5 and remind-at 4 are from basal commit
// 12171314ceacec4b1202cb8e6e3d1d40e22e5ee8, where each one delivers its digest
// before resolving the board wait. remind-at 5 is from basal commit
// e5245b07, where its manifest marks the fire time as a due date (`fire_is_due`)
// so the board can show it. review-findings 1 is from basal commit 67cd63fb: it
// wakes the agent that instantiated it when a reviewer comments on one repository's pull
// requests. docs-proposals 1 is from basal commit 84331c13: it wakes the agent
// that instantiated it with each pending Magic Context proposal to edit one
// project's ARCHITECTURE.md or STRUCTURE.md. Version 2 is from basal commit c37f9a29
// and fixes the pending-state check. Older versions stay embedded because running
// instances keep the version they were created from; github-ci-watch
// v2 is from CortexKit/basal commit 07188f6f36676c2d43cecaa1761896b6beb04027
// under templates/github-ci-watch/. Basal calls scripts flow.js; most embedded
// copies use core's script.js name. github-commit-ci is authored here against
// Plexus's v2 workflow identity fields and flow-wait-resolve/v1, which resolves
// board waits as met or failed.
// github-repo-events 1 is from basal commit 65730f91: it sends the creating
// agent a standing digest of issues, pull requests and releases in one GitHub
// repository.
// board-tidy 1 is from Basal commit 06eb561a: it reminds the agent about its
// own board and unsettled work without changing any board items. Version 2 is
// from basal commit 5645e347: it drops the commit-or-decline line when a peer
// already waits on an item that is on the agent's board, and asks the agent to
// restore or tell the peer when that item is gone. remind-at 6, watch-file
// 5, watch-git 5, watch-github 7, github-ci-watch 3, github-repo-events 2,
// review-findings 2, docs-proposals 3 and board-tidy 3 are from basal commit
// 0f83b40f and add display metadata only. board-tidy 4 is from basal commit
// e445f169: it nudges planned items that sit unchanged, says how often their
// date was pushed back, and asks to start or block them rather than re-date.
pub(super) const PACKAGES: &[Package] = &[
    package!("watch-file", 3),
    package!("watch-file", 4),
    package!("watch-file", 5),
    package!("watch-git", 3),
    package!("watch-git", 4),
    package!("watch-git", 5),
    package!("watch-github", 4),
    package!("watch-github", 5),
    package!("watch-github", 7),
    package!("remind-at", 3),
    package!("remind-at", 4),
    package!("remind-at", 5),
    package!("remind-at", 6),
    package!("review-findings", 1),
    package!("review-findings", 2),
    package!("docs-proposals", 1),
    package!("docs-proposals", 2, "flow.js"),
    package!("docs-proposals", 3, "flow.js"),
    package!("github-ci-watch", 2),
    package!("github-ci-watch", 3),
    package!("github-commit-ci", 1),
    package!("github-commit-ci", 2),
    package!("github-repo-events", 1),
    package!("github-repo-events", 2),
    package!("board-tidy", 1),
    package!("board-tidy", 2, "flow.js"),
    package!("board-tidy", 3, "flow.js"),
    package!("board-tidy", 4, "flow.js"),
    package!("board-tidy", 5, "flow.js"),
    package!("board-tidy", 7, "flow.js"),
    package!("board-tidy", 8, "flow.js"),
    package!("board-tidy", 9, "flow.js"),
];

pub fn read(id: &str, version: u64, name: &str) -> std::io::Result<&'static str> {
    let source = PACKAGES
        .iter()
        .find(|package| package.id == id && package.version == version)
        .and_then(|package| match name {
            "script.js" => Some(package.script),
            "manifest.json" => Some(package.manifest),
            _ => None,
        });
    source.ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))
}

pub(crate) fn latest_version(id: &str) -> Option<u64> {
    PACKAGES
        .iter()
        .filter(|package| package.id == id)
        .map(|package| package.version)
        .max()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn a_first_version_manifest_carries_no_changes() {
        // Basal refuses to register a version 1 manifest that has `changes`
        // (`changes_on_first_version`): it has no earlier version to compare
        // against. The refused package never reaches the approval card, so no
        // agent can instantiate it.
        for package in PACKAGES.iter().filter(|package| package.version == 1) {
            let manifest: serde_json::Value = serde_json::from_str(package.manifest).unwrap();
            assert!(
                manifest.get("changes").is_none(),
                "{} 1 must describe itself in `explanation`, not `changes`",
                package.id
            );
        }
    }

    #[test]
    fn first_party_flow_asset_and_code_hashes_match_pins() {
        // Pin each asset file separately so neither registration code nor a
        // shared package-hash implementation can silently accept changed bytes.
        let pins = [
            (
                "watch-file",
                3,
                "1b95eaa4207a174d586c878430d9f7659b0fa6d0f8e925038ebcd826e6a3a2cd",
                "1a0894424e47be0e389119f5f458754dbc88b70c31c151a922bd7f3498062833",
            ),
            (
                "watch-file",
                4,
                "fdb207e8dd7c8f7f1914c44283cbd49853a1acb6fa81b3997c2463de1d8f8f6b",
                "989e52a97b1f1ddbf42844fc6bba218468d429533a3e76bc983fbb586d4bd605",
            ),
            (
                "watch-file",
                5,
                "7540d8b9cdaa148f54cd57689befc9bfd54e1898f27d9604220de876a7587054",
                "989e52a97b1f1ddbf42844fc6bba218468d429533a3e76bc983fbb586d4bd605",
            ),
            (
                "watch-git",
                3,
                "bd76b4de8e6e27c1a3ae22237fb21dc040a9b68588bff02ef25812411c0fcf0f",
                "9fbe95cd0ae72b9b2c63408010ed244500a4faa2d857240efbaae0106d4d2e05",
            ),
            (
                "watch-git",
                4,
                "a326b10f35195fda3f0066f92d3ab1e0e58ac163876a39aa496558dba15ac577",
                "809a8e47a103ca0cb51959350af9e0bce98c17fe35aaec44bea8e3a3311727e0",
            ),
            (
                "watch-git",
                5,
                "c6cfc3660469397a6a981db3308aae6b2ad34f5660c68498d1b7746e19bdab60",
                "809a8e47a103ca0cb51959350af9e0bce98c17fe35aaec44bea8e3a3311727e0",
            ),
            (
                "watch-github",
                4,
                "9ad45f91ead54153742107dbd577227db7b07c1d3289a9312d78f849ed857cc4",
                "31fa917bc9e09171c29aa06fd62acffb0b4a27fc08bfd51797241877e45dbc1c",
            ),
            (
                "watch-github",
                5,
                "2db1ea7a70aaf5f1a333e969b5220080790d6dfc5ef441862f26a16e6b590ec4",
                "cc5c5de2052039eecf48c8c33466cf5f184b60dfe9d0c4966b561502ec19e2d2",
            ),
            (
                "watch-github",
                7,
                "5cb8ff41af1d47234169764a90cc08d34b7b88246cb95bf41cc2615cadecc330",
                "5b16d30e4906f9ce84c4e8cd54bc660505afb7989810f851ff68c11333b0ee30",
            ),
            (
                "remind-at",
                3,
                "7181369f4a8accab271d9a1abc74dde26656421ea87112f66872b7d07c85d7a7",
                "340a40f7f7a076d1b259a85f6596733cd6d33cc0bdc465c3f6cc6c023cf3435f",
            ),
            (
                "remind-at",
                4,
                "81eae15f0bc90f13755c1485e4973285d997f42dfadc4dcb24332d2f25dc143c",
                "7a4aaaffe935f7362aff3d5a74b94a3c69659c0355fed2e67f86a706e606aee5",
            ),
            (
                "remind-at",
                5,
                "32a13ec69f0f25b11c66af1bf47f4819c9c85d67c6b926e1e814a64019c04a50",
                "7a4aaaffe935f7362aff3d5a74b94a3c69659c0355fed2e67f86a706e606aee5",
            ),
            (
                "remind-at",
                6,
                "5136b32fa16fb5e340bbf77702eb53ba4bd91b7bd6e7cee7a563ce69220584cf",
                "7a4aaaffe935f7362aff3d5a74b94a3c69659c0355fed2e67f86a706e606aee5",
            ),
            (
                "review-findings",
                1,
                "487b6a487608c5c1859cd2fd1f376979ace8001f60fa31d0fd2b6ca04c1b389f",
                "8bee1ae187a02455a8cdcbe851f5727d2407903175f69efcc8085d78f1b45256",
            ),
            (
                "review-findings",
                2,
                "549adb8f14319765ccc1aa9a739d11da8387c3ed3cd51d10730713ca853600d1",
                "8bee1ae187a02455a8cdcbe851f5727d2407903175f69efcc8085d78f1b45256",
            ),
            (
                "docs-proposals",
                1,
                "5b74ac8f790d2d70c24d73d48a5b43f1a7cb220517a4aac795e7fb8c8922c6b0",
                "8f14db362418963596285ecbd2595642ff500b8e90495cc3d7af03bcc6a19885",
            ),
            (
                "docs-proposals",
                2,
                "f6a1cccdf55e29fcc6698a50085e3e8b92ceeb7ef2dadcbf64dabf76a1cfc21f",
                "fe30897b6b1ce712f65a5af9e4a5f5d77a1d5d70355aefe00a257026f1b876e0",
            ),
            (
                "docs-proposals",
                3,
                "b47ca1e52e2105ea0f46999a5994e338487bf9dc9a71fc52d95eb699a149a64c",
                "fe30897b6b1ce712f65a5af9e4a5f5d77a1d5d70355aefe00a257026f1b876e0",
            ),
            (
                "github-ci-watch",
                2,
                "8894f581f5880a31adf12d41134f0f42c1fba04560f85e18ca2078522c6d5da3",
                "60f7457478b212020518bd291f314b477b913c25ec83cbe8812f755964e5f3ea",
            ),
            (
                "github-ci-watch",
                3,
                "8b845c84463f15e6fa880249ae1d8058ad5a9b23d814c5d3a54151a56210359f",
                "60f7457478b212020518bd291f314b477b913c25ec83cbe8812f755964e5f3ea",
            ),
            (
                "github-commit-ci",
                1,
                "c231f511f3d643f5d6b2f2bb6b8e374371945840811c8d7d15d1b137e6c5ccc6",
                "2718e2300a8667e9befdb0c962d577ca1f8992ed0ab86565ef6d468cda94d098",
            ),
            (
                "github-commit-ci",
                2,
                "a2a7b6c17f9d30f06ba26051e2e7f05ae8fb7b7e6c6f89f82a71ee8bf94f9285",
                "2718e2300a8667e9befdb0c962d577ca1f8992ed0ab86565ef6d468cda94d098",
            ),
            (
                "github-repo-events",
                1,
                "16f9aa621cbc5365e1925098f72ce85481a7b7aa48fc2017a508c5b2d83a18b5",
                "87e22d645095c6fd0c3b269ec09984f64268d1a3fe0f374be96ed685c2039475",
            ),
            (
                "github-repo-events",
                2,
                "defd894a75c59a5fb3025933cb1c7cb4cd0d5de0b7ba66c3b90150338830fe97",
                "87e22d645095c6fd0c3b269ec09984f64268d1a3fe0f374be96ed685c2039475",
            ),
            (
                "board-tidy",
                1,
                "816d25cdcf835121e2e6ec26b13d0ffefb661133ad5c480076a76e462151cefc",
                "83eff8c4c93cbaf3085c7cc42dd1721c68eee0ab7b3469151fc49dd45888ddac",
            ),
            (
                "board-tidy",
                2,
                "88020bf593d33a1e39d9a193f84025dd2e03b654a8d88ac4837e6170df05d497",
                "1825be223e0ecdae638d48221052f7f66ed53d56ee3e98cc8ba5e0606cef7294",
            ),
            (
                "board-tidy",
                3,
                "92059f53ec40d6a2d33358f06dbf32467a107669a223845f0278697291300882",
                "1825be223e0ecdae638d48221052f7f66ed53d56ee3e98cc8ba5e0606cef7294",
            ),
            (
                "board-tidy",
                4,
                "667dc91f0b8ed915b3c1ebf1f77a44a1afbc4798d729d748f048fb3a8045b319",
                "af2ab8ced1c95d8e29b4cc37eefd898151f2a52bcedbf0f734f186da654ab8a9",
            ),
            (
                "board-tidy",
                5,
                "b1789f02049dbf948f6a9e16f5cb9d60ba1057378e16de72ff47b7175fa15266",
                "e97c91727822181c5f8d5f2c49bbb35d966e78757b7f5169869d0683f37ca5c8",
            ),
            (
                "board-tidy",
                7,
                "2a60b9dabd3ebd326c3922a14cd7bdd8c2dfc3e8c5299e32f304bc0558a9d455",
                "db3bb739b5fb032c657837e1a8e486292a5f934aace50b5b2a308e9224ac95b6",
            ),
            (
                "board-tidy",
                8,
                "6493716c706b2d52ab763d2298486b0f88cd7c2bde082d00286e9a6f2a72d65b",
                "8dc04b8e127fc35bf975f319677f604b39117c126dacabc616b90e918d8adfd1",
            ),
            (
                "board-tidy",
                9,
                "82fede40522dfcc8682a66d31f7cb0f760dfadfd1360f17a765d9af25dafd3fa",
                "b1d0b9c7487ed4e87c414c6f20566764b41f130b91be9f1df21f315e9a658e5b",
            ),
        ];
        assert_eq!(PACKAGES.len(), pins.len());
        for (id, version, manifest_hash, script_hash) in pins {
            for (name, expected) in [("manifest.json", manifest_hash), ("script.js", script_hash)] {
                let bytes = read(id, version, name).unwrap().as_bytes();
                assert_eq!(
                    format!("{:x}", Sha256::digest(bytes)),
                    expected,
                    "{id}/{version}/{name}"
                );
            }
        }

        let code_hash_pins = [
            (
                "remind-at",
                3,
                "23781cae4a07cd419db5356bfa3b5d92243049a1671a497ee5db63a20c80a5e7",
            ),
            (
                "watch-file",
                3,
                "a7e71cc627ab959e3ae865897e7969615da0a6ca143cf12249fae6942643448b",
            ),
            (
                "watch-git",
                3,
                "00591a182c2cac5c967fe90b6f24666f640c50f31bc86588abda0cd70c37668d",
            ),
            (
                "watch-github",
                4,
                "be36df261ee3ca6d14fea5b826e0e682c800c5b36380cf7dd2dd96c547f70da1",
            ),
            // Basal's own code hash for remind-at 5 at commit e5245b07.
            (
                "remind-at",
                5,
                "67d25291925f2f0d101610337cc942f1ce42337206f492605fe5f38677d12602",
            ),
            // Basal's own code hash for review-findings 1 at commit 67cd63fb.
            (
                "review-findings",
                1,
                "a1c9e2544e2e495a47a0ff7a0588128aea5fe5302491cf38c9aa0cc7665910b3",
            ),
            // Basal's own code hash for docs-proposals 1 at commit 84331c13.
            (
                "docs-proposals",
                1,
                "8e072f6e6a85f0419fe4a7d803fe33ee7e05cb7a6e8cefbe7617903554acb279",
            ),
            (
                "docs-proposals",
                2,
                "cd0fb0a49d75a4325aec4a073e36e8636851ba3874c31b10f2972285af85d739",
            ),
            // Basal's own code hash for github-repo-events 1 at commit 65730f91.
            (
                "github-repo-events",
                1,
                "a254b4a07c66accf89dfb1f682010c8d76661ab0ef0f1341da8fe5b5a13b77c7",
            ),
            // Expected code hash from Basal's original board-tidy 1 template.
            (
                "board-tidy",
                1,
                "fc76e0aaf45beab23e00cdf78aca92f7afcbaff1032771a2ce4ad6d88736b00e",
            ),
            // Basal's own code hash for board-tidy 2 at commit 5645e347.
            (
                "board-tidy",
                2,
                "986b926f473010dd3a609495b15b01231c4fd6e97db0c9dd6280b7c00c5cedc1",
            ),
            // Basal's own code hash for remind-at 6 at commit 0f83b40f.
            (
                "remind-at",
                6,
                "2e1c36e3fdcd315c75f1abff7274876dc404dc1be22ea98e4fe739b5d804e774",
            ),
            // Basal's own code hash for watch-file 5 at commit 0f83b40f.
            (
                "watch-file",
                5,
                "bbb7250b3790492ab46416c0a97b8f56e20ac8f9135713cda7637e6f9634b844",
            ),
            // Basal's own code hash for watch-git 5 at commit 0f83b40f.
            (
                "watch-git",
                5,
                "c391a2c622dabe6060e1142eb5c151b13ea1c5f0bdb609d2e4358738501a76ff",
            ),
            // Basal's own code hash for watch-github 7 at commit 0f83b40f.
            (
                "watch-github",
                7,
                "7cf84ef9cf4d899de0741f55006208b1415568b9340a9787f9865ec7c11a18a0",
            ),
            // Basal's own code hash for github-ci-watch 3 at commit 0f83b40f.
            (
                "github-ci-watch",
                3,
                "f30215d8cf366df8315f3ea18baa700d6dc8833d07185cbf0cd8b6b07772b7f0",
            ),
            (
                "github-commit-ci",
                2,
                "791b82a0240d0d213a7702e700281d6245779eae1d7e246d060154fe55e9e234",
            ),
            // Basal's own code hash for github-repo-events 2 at commit 0f83b40f.
            (
                "github-repo-events",
                2,
                "063e55a6a8e650d7597221e154792da5c347ae9705682aeafed7e30fa2bea286",
            ),
            // Basal's own code hash for review-findings 2 at commit 0f83b40f.
            (
                "review-findings",
                2,
                "db295b127bfc3aebe0e4adbed4b4d1448938024f52c778e8fe51cb436d6df024",
            ),
            // Basal's own code hash for docs-proposals 3 at commit 0f83b40f.
            (
                "docs-proposals",
                3,
                "aa64d6ae7a36047c38c6849664d58948995c9a779916ef7da851f7fd6b0e7ff0",
            ),
            // Basal's own code hash for board-tidy 3 at commit 0f83b40f.
            (
                "board-tidy",
                3,
                "749192e6351f2f1c47dec9f952e06dd76354ae79566bf2d6a1eaa4bd0c3fbc0c",
            ),
            // Basal's own code hash for board-tidy 4 at commit e445f169.
            (
                "board-tidy",
                4,
                "fbd6446690ab332eb042c9b07b14dd8339e908aa5adc072cdaf0176c8f0f2d00",
            ),
            // Basal's own code hash for board-tidy 5 at commit ed514aed.
            (
                "board-tidy",
                5,
                "2265ee127b7867337c6824b03deb1a27fd555899f71bc0514f3346a775412fa6",
            ),
            (
                "board-tidy",
                7,
                "0b118958cff48fcc24739e775329356a9db2ffea40a4b226e675b4dd2f834dd0",
            ),
            (
                "board-tidy",
                8,
                "7f36e9104cb6a02e878299da6e3c0019db992a3c1321b6154babaf7a8d07c24d",
            ),
            (
                "board-tidy",
                9,
                "3d3b72862bbb7b6cb4b201f0f64beb675551f35a8f8882bf1476d23680e2911e",
            ),
        ];
        for (id, version, expected) in code_hash_pins {
            let package = PACKAGES
                .iter()
                .find(|package| package.id == id && package.version == version)
                .unwrap();
            assert_eq!(
                prefrontal_core_store::flow_install::code_hash(package.script, package.manifest),
                expected,
                "{id}/{version} code hash"
            );
        }
    }

    // Basal refuses to register a package whose manifest has no `explanation`, the text the
    // operator reads on the approval card, and a version after the first without `changes`,
    // shown as What changed. A new version missing either never registers, so agents can't
    // instantiate it, and nothing but a log line says why. Versions basal registered before
    // it required these fields keep their approved bytes and are listed here; a new version
    // of any of them needs both like every other package.
    const REGISTERED_BEFORE_EXPLANATIONS: &[(&str, u64)] = &[
        ("github-ci-watch", 2),
        ("github-commit-ci", 1),
        ("remind-at", 5),
        ("review-findings", 1),
        ("watch-file", 4),
        ("watch-git", 4),
        ("watch-github", 5),
    ];

    #[test]
    fn newest_version_of_every_package_explains_itself_for_the_approval_card() {
        let mut newest = std::collections::BTreeMap::new();
        for package in PACKAGES {
            let version = newest.entry(package.id).or_insert(package.version);
            *version = (*version).max(package.version);
        }
        for (id, version) in newest {
            if REGISTERED_BEFORE_EXPLANATIONS.contains(&(id, version)) {
                continue;
            }
            let manifest: serde_json::Value =
                serde_json::from_str(read(id, version, "manifest.json").unwrap()).unwrap();
            let explanation = manifest["explanation"].as_str().unwrap_or_default();
            assert!(
                !explanation.trim().is_empty(),
                "{id} {version} has no explanation"
            );
            let changes = manifest["changes"].as_str().unwrap_or_default();
            assert!(
                version == 1 || !changes.trim().is_empty(),
                "{id} {version} has no changes"
            );
            // Basal also refuses an explanation over 1,500 Unicode scalar values
            // (board-tidy 9 never registered because of it).
            assert!(
                explanation.chars().count() <= 1500,
                "{id} {version} explanation is {} characters, over Basal's 1,500",
                explanation.chars().count()
            );
        }
    }
}
