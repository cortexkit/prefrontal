//! One computer with skill packages and fetched GitHub skills, for tests.

use super::*;
use crate::catalog_blob::{digest, BlobCache};
use crate::catalog_generation::{CatalogPin, PackageKind, Publisher};
use prefrontal_test_support::ScratchDir;
use std::fs;

pub const PACKAGE: &str = "@example/skill-folder-check";

pub const REFERENCE: &str = "github:example/demo#folder-check";

pub const SKILL: &str = "---\nname: folder-check\ndescription: Check folders.\n---\nCheck them.\n";

pub fn ustar(files: &[(&str, u32, &[u8])]) -> Vec<u8> {
    let mut archive = Vec::new();
    for (path, mode, bytes) in files {
        let mut header = [0u8; 512];
        header[..path.len()].copy_from_slice(path.as_bytes());
        header[100..108].copy_from_slice(format!("{mode:07o}\0").as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", bytes.len()).as_bytes());
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|byte| usize::from(*byte)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend_from_slice(bytes);
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.resize(archive.len() + 1024, 0);
    archive
}

/// One computer: a home of its own, the module's data folder and its caches.
pub struct Computer {
    pub scratch: ScratchDir,
    pub sources: Sources,
    pub cache: BlobCache,
}

impl Computer {
    pub fn new(name: &str) -> Self {
        // The program does this once when it starts; a client can't be built without it.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let scratch = ScratchDir::new(name);
        fs::create_dir(scratch.join("home")).unwrap();
        let sources = Sources::test(
            scratch.join("data"),
            scratch.join("home"),
            "http://127.0.0.1:1",
        );
        let cache = BlobCache::new(scratch.join("blobs")).with_github_skills(sources.clone());
        Self {
            scratch,
            sources,
            cache,
        }
    }

    pub fn skills(&self) -> PathBuf {
        self.scratch.join("home/.agents/skills")
    }

    pub fn folder(&self) -> PathBuf {
        self.skills().join("folder-check")
    }

    pub fn text(&self) -> String {
        fs::read_to_string(self.folder().join("SKILL.md")).unwrap()
    }

    /// Put a package's signed files in the cache, as an install does.
    pub fn package(&self, name: &str, version: &str, files: &[(&str, u32, &[u8])]) -> CatalogPin {
        self.package_with(name, version, files, json!([]))
    }

    pub fn package_with(
        &self,
        name: &str,
        version: &str,
        files: &[(&str, u32, &[u8])],
        scripts: Value,
    ) -> CatalogPin {
        let listed: Vec<_> = files
            .iter()
            .map(|(path, _, bytes)| json!({"path": path, "sha256": digest(bytes), "bytes": bytes.len()}))
            .collect();
        let manifest = serde_json::to_vec(&json!({
            "schema": "ck-package/v1", "name": name, "version": version, "kind": "skill",
            "title": "Folder check", "summary": "Checks folders", "license": "MIT",
            "source": "https://example.test/skill",
            "requires": {"capabilities": [], "packages": {}}, "files": listed,
            "body": {"entry": "SKILL.md", "audience": "user", "scripts": scripts},
        }))
        .unwrap();
        let mut members = vec![("ck.json", 0o644, manifest.as_slice())];
        members.extend_from_slice(files);
        let archive = ustar(&members);
        let (manifest_sha256, archive_sha256) = (digest(&manifest), digest(&archive));
        self.cache.store(&manifest_sha256, &manifest).unwrap();
        self.cache.store(&archive_sha256, &archive).unwrap();
        let fingerprint = "3".repeat(64);
        CatalogPin {
            name: name.into(),
            version: version.into(),
            incarnation: Some("fixture".into()),
            kind: PackageKind::Skill,
            manifest_sha256,
            archive_sha256,
            publisher_fingerprint: fingerprint.clone(),
            publisher: Some(Publisher {
                scope: name.split('/').next().unwrap().into(),
                fingerprint,
                first_party: false,
            }),
            root: true,
            github: None,
        }
    }

    pub fn simple(&self, version: &str) -> CatalogPin {
        let text = format!("{SKILL}Version {version}\n");
        self.package(PACKAGE, version, &[("SKILL.md", 0o644, text.as_bytes())])
    }

    /// A GitHub skill whose files are already fetched and checked.
    pub fn github(&self, reference: &str, text: &str) -> Entry {
        let bundle = Bundle {
            folder: "skills/folder-check".into(),
            files: vec![File {
                path: "SKILL.md".into(),
                mode: "100644".into(),
                bytes: text.as_bytes().to_vec(),
            }],
        };
        let entry = entry_from_parts(
            reference,
            &"1".repeat(40),
            &content_hash(&bundle.files).unwrap(),
        )
        .unwrap();
        self.sources.save(&entry, &bundle).unwrap();
        entry
    }

    pub fn wanted(&self, pin: &CatalogPin) -> Wanted {
        Wanted::from_pin(pin, &self.cache).unwrap()
    }

    /// One install pass in which every wanted skill is also locked.
    pub fn pass(&self, wanted: &[Wanted]) -> BTreeMap<String, CatalogRefusal> {
        let locked = wanted.iter().map(|entry| entry.name().to_owned()).collect();
        self.sources.reconcile_locked(wanted, &locked)
    }

    /// Everything in the skills folder except `folder-check`.
    pub fn others(&self) -> Vec<String> {
        fs::read_dir(self.skills())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != "folder-check")
            .collect()
    }
}
