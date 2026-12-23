use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use base64::{engine::general_purpose::STANDARD, Engine};
use prefrontal_base::catalog_install::INSTALL_GENERATION_OP;
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};

use crate::catalog_blob::{digest, BlobCache, CatalogWire};
use crate::catalog_consumer::{CatalogConsumer, CHECK_OP};
use crate::catalog_generation::{CatalogPin, CatalogRefusal};
use crate::manager_runtime::ManagerRuntime;

pub(crate) const MASON: &str = "prefrontal/worker.swe@1";
pub(crate) const READER: &str = "prefrontal/reader@1";
pub(crate) const PANELIST: &str = "prefrontal/panelist@1";
pub(crate) const READ: &str = "code.read/v1";
pub(crate) const EDIT: &str = "code.edit/v1";
pub(crate) const EXTRA: &str = "plugin:test.worker/v1";

#[derive(Default)]
pub(crate) struct Wire {
    install: Mutex<InstallReply>,
    blobs: BTreeMap<String, Vec<u8>>,
}

#[derive(Default)]
struct InstallReply {
    generation: u64,
    locked: Vec<Value>,
    active: Value,
}

#[async_trait::async_trait]
impl CatalogWire for Wire {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        let result = match method {
            INSTALL_GENERATION_OP => {
                let install = self.install.lock().unwrap();
                json!({"generation":install.generation,"locked":install.locked,"active":install.active,"ready":[]})
            }
            "catalog.read_blob" => {
                let bytes = &self.blobs[params["sha256"].as_str().unwrap()];
                json!({"offset":0,"total":bytes.len(),"bytes":STANDARD.encode(bytes)})
            }
            _ => panic!("unexpected catalog call {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}

impl Wire {
    pub(crate) fn set_install(&self, id: &str, pins: &[CatalogPin]) {
        let locked = pins
            .iter()
            .map(|pin| {
                let incarnation = pin.incarnation.as_ref().expect("install pin incarnation");
                json!({"name":pin.name,"incarnation":incarnation})
            })
            .collect();
        let mut install = self.install.lock().unwrap();
        *install = InstallReply {
            generation: install.generation + 1,
            locked,
            active: generation(id, pins),
        };
    }

    pub(crate) fn package(
        &mut self,
        name: &str,
        kind: &str,
        prompt: &str,
        body: Value,
        packages: Value,
    ) -> CatalogPin {
        let manifest = serde_json::to_vec(&json!({
            "schema":"ck-package/v1", "name": name, "version":"1.0.0", "kind": kind,
            "summary":"Worker acceptance role", "license":"MIT", "source":"https://example.test/role",
            "requires":{"capabilities":[],"packages":packages},
            "files":[{"path":"prompt.jinja","sha256":digest(prompt.as_bytes()),"bytes":prompt.len()}],
            "body":body,
        })).unwrap();
        let archive = tar(&[("ck.json", &manifest), ("prompt.jinja", prompt.as_bytes())]);
        let manifest_sha256 = digest(&manifest);
        let archive_sha256 = digest(&archive);
        self.blobs.insert(manifest_sha256.clone(), manifest);
        self.blobs.insert(archive_sha256.clone(), archive);
        serde_json::from_value(json!({
            "name":name,"version":"1.0.0","kind":kind,"incarnation":&digest(name.as_bytes())[..32],
            "manifest_sha256":manifest_sha256,
            "archive_sha256":archive_sha256,"publisher_fingerprint":"03".repeat(32),"root":kind=="persona",
        })).unwrap()
    }

    pub(crate) fn worker(&mut self, name: &str, contract: &str, prompt: &str) -> CatalogPin {
        let mut tags = vec![READ, EXTRA];
        if contract == MASON {
            tags.push(EDIT);
        }
        self.package(
            name,
            "role",
            prompt,
            json!({
                "prompt":"prompt.jinja", "implements":contract, "capabilities":tags,
            }),
            json!({}),
        )
    }

    pub(crate) fn attach(
        self: &Arc<Self>,
        rt: &ManagerRuntime,
        root: &ScratchDir,
    ) -> Arc<CatalogConsumer> {
        rt.persona
            .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
                self.clone(),
                BlobCache::new(root.path().join("blobs")),
            )))
    }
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

pub(crate) fn generation(id: &str, pins: &[CatalogPin]) -> Value {
    json!({"target":"install","generation_id":id,"state":"active","closure":pins,
        "pin_digest":digest(id.as_bytes()),"created_at_ms":100,"activated_at_ms":200})
}

pub(crate) async fn check_install(
    consumer: &CatalogConsumer,
    pins: &[CatalogPin],
) -> Result<Value, CatalogRefusal> {
    consumer
        .internal(
            Some(&subc_protocol::Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            CHECK_OP,
            json!({"plan_id":"worker-role-acceptance","packages":pins}),
        )
        .await
}
