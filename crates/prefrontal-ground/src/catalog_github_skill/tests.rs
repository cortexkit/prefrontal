mod fetch_tests;

use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use prefrontal_test_support::ScratchDir;
use serde_json::Value;
use std::fs;
use std::sync::Arc;

const VECTORS: &str = include_str!("../../../../test-vectors/ck-catalog-v1/github-skills.json");
const FIRST_TEXT: &[u8] = b"---\nname: folder-check\ndescription: Check folders.\n---\nOld text\n";
const NEXT_TEXT: &[u8] = b"---\nname: folder-check\ndescription: Check folders.\n---\nNew text\n";

#[test]
fn github_skill_content_hash_vectors() {
    let vectors: Value = serde_json::from_str(VECTORS).unwrap();
    for case in vectors["content_hashes"].as_array().unwrap() {
        let files = case["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|file| File {
                path: file["path"].as_str().unwrap().into(),
                mode: file["mode"].as_str().unwrap().into(),
                bytes: STANDARD
                    .decode(file["bytes_base64"].as_str().unwrap())
                    .unwrap(),
            })
            .collect::<Vec<_>>();
        let expect = &case["expect"];
        match content_hash(&files) {
            Ok(hash) => {
                let listing = content_listing(&files).unwrap();
                assert_eq!(expect["ok"], true, "{}", case["name"]);
                assert_eq!(expect["listing"], listing, "{}", case["name"]);
                assert_eq!(expect["content_sha256"], hash, "{}", case["name"]);
            }
            Err(error) => {
                assert_eq!(expect["ok"], false, "{}", case["name"]);
                let any = "github:example-org/demo#folder-check";
                let any = entry_from_parts(any, &"1".repeat(40), &"2".repeat(64)).unwrap();
                assert_eq!(expect["code"], error.refusal(&any).code, "{}", case["name"]);
            }
        }
    }
}
