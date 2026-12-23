use crate::catalog_blob::digest;
use crate::catalog_generation::{CatalogPin, PackageKind};
use serde_json::{json, Value};

const NAME: &str = "@example/hello-flow";
const ID: &str = "example--hello-flow";
const SCRIPT: &str = "// hello pack script\n";

fn flow_json() -> String {
    json!({"format":1,"id":ID,"version":3,"purpose":"Say hello on a schedule.",
        "trigger":{"schedule":{"interval":"15m"}}})
    .to_string()
}

fn tar(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut archive = Vec::new();
    for (name, bytes) in members {
        let mut header = [0u8; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", bytes.len()).as_bytes());
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|byte| *byte as usize).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend_from_slice(bytes);
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.resize(archive.len() + 1024, 0);
    archive
}

fn package(flow: &str) -> (CatalogPin, Vec<u8>, Vec<u8>) {
    package_named(NAME, flow)
}

fn package_named(name: &str, flow: &str) -> (CatalogPin, Vec<u8>, Vec<u8>) {
    let members: [(&str, &[u8]); 2] = [
        ("flow.json", flow.as_bytes()),
        ("flow.js", SCRIPT.as_bytes()),
    ];
    let files: Vec<Value> = members
        .iter()
        .map(|(path, bytes)| json!({"path":path,"sha256":digest(bytes),"bytes":bytes.len()}))
        .collect();
    let manifest = serde_json::to_vec(&json!({"schema":"ck-package/v1","name":name,"version":"1.0.0",
        "kind":"flow","summary":"Hello pack","license":"MIT","source":"https://example.test/claimed",
        "requires":{"capabilities":[],"packages":{}},"files":files,
        "body":{"manifest":"flow.json","script":"flow.js"}}))
    .unwrap();
    let mut all = vec![("ck.json", manifest.as_slice())];
    all.extend(members);
    let archive = tar(&all);
    let pin = CatalogPin {
        incarnation: None,
        name: name.into(),
        version: "1.0.0".into(),
        kind: PackageKind::Flow,
        manifest_sha256: digest(&manifest),
        archive_sha256: digest(&archive),
        github: None,
        publisher_fingerprint: "3".repeat(64),
        publisher: None,
        root: false,
    };
    (pin, manifest, archive)
}

pub(crate) fn fixture_package() -> (CatalogPin, Vec<u8>, Vec<u8>) {
    package(&flow_json())
}
