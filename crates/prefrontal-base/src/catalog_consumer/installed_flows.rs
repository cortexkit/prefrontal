use super::{decode_result, CatalogConsumer, CatalogRefusal, PackageKind};
use crate::bus::entorhinal_changes::Refresh;
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::watch;

pub const INSTALLED_OP: &str = "catalog.installed";

/// Display metadata for a catalog flow active on this computer. Automations
/// owns the installed package and its executable material.
#[derive(Debug, PartialEq, Eq)]
pub struct InstalledFlow {
    pub version: String,
    pub title: Option<String>,
    pub summary: Option<String>,
}

pub type InstalledFlows = BTreeMap<String, InstalledFlow>;

#[derive(Deserialize)]
struct Listing {
    packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    version: String,
    kind: PackageKind,
    here: Option<String>,
    pinned: Option<bool>,
    title: Option<String>,
    summary: Option<String>,
}

impl CatalogConsumer {
    pub fn installed_flows(&self) -> Arc<InstalledFlows> {
        self.install_roles
            .flows
            .borrow()
            .clone()
            .unwrap_or_default()
    }

    pub fn installed_flow_changes(&self) -> watch::Receiver<Option<Arc<InstalledFlows>>> {
        self.install_roles.flows.subscribe()
    }

    /// Refresh the active flow list with the read-only `catalog.installed` query.
    pub async fn read_installed_flows(&self) -> Result<(), CatalogRefusal> {
        let reply = self.wire.call(INSTALLED_OP, json!({})).await?;
        let listing: Listing = decode_result(&reply)?;
        let mut ranked: BTreeMap<String, (bool, InstalledFlow)> = BTreeMap::new();
        for package in listing.packages.into_iter().filter(|package| {
            package.kind == PackageKind::Flow && package.here.as_deref() == Some("active")
        }) {
            // Two rows can share a name while an update waits: the old active
            // copy carries `pinned: false` and the selected version carries
            // `pinned: true`. The configuration page shows what actually runs
            // on this computer, so the waiting selected row never replaces the
            // running copy here; among active rows the selected (pinned) one
            // wins. A missing `pinned` predates the marker and counts as
            // selected, matching the old samples.
            let preferred = package.pinned != Some(false);
            let flow = InstalledFlow {
                version: package.version,
                title: package.title.filter(|text| !text.trim().is_empty()),
                summary: package.summary.filter(|text| !text.trim().is_empty()),
            };
            match ranked.get(&package.name) {
                Some((existing_preferred, _)) if *existing_preferred && !preferred => {}
                _ => {
                    ranked.insert(package.name, (preferred, flow));
                }
            }
        }
        let active: InstalledFlows = ranked
            .into_iter()
            .map(|(name, (_, flow))| (name, flow))
            .collect();
        if self.install_roles.flows.borrow().as_deref() == Some(&active) {
            return Ok(());
        }
        // Runs once per change and once after a start. The list is replaced
        // only afterwards, so a failed write is tried again by the next read.
        if let Some(store) = self.install_roles.store() {
            store
                .retry_ability_flows(active.keys().map(String::as_str))
                .map_err(super::store_error)?;
        }
        self.install_roles
            .flows
            .send_replace(Some(Arc::new(active)));
        Ok(())
    }

    pub async fn follow_installed_flows(&self, wake: &Refresh) {
        const INITIAL: Duration = Duration::from_millis(100);
        const MAX: Duration = Duration::from_secs(5);
        let mut retry = INITIAL;
        loop {
            match self.read_installed_flows().await {
                Ok(()) => {
                    retry = INITIAL;
                    wake.wait().await;
                }
                Err(error) => {
                    if retry == INITIAL {
                        tracing::warn!(code = %error.code, "could not refresh the installed flow list");
                    }
                    tokio::select! {
                        _ = wake.wait() => {},
                        _ = tokio::time::sleep(retry) => {},
                    }
                    retry = (retry * 2).min(MAX);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog_blob::{digest, BlobCache, CatalogWire};
    use serde_json::Value;

    const AUTO_UPDATE_FILES: [(&str, &[u8]); 4] = [
        ("README.md", include_bytes!("../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/README.md")),
        ("inventory.json", include_bytes!("../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/inventory.json")),
        ("switch.json", include_bytes!("../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/switch.json")),
        ("memory-profile-package-asks.json", include_bytes!("../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/memory-profile-package-asks.json")),
    ];
    const AUTO_UPDATE_SUMS: &[u8] = include_bytes!(
        "../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/SHA256SUMS"
    );

    #[test]
    fn auto_updates_recordings_match_producer_checksums() {
        assert_eq!(
            digest(AUTO_UPDATE_SUMS),
            "cc5cb544ff537a757105c70a5f251d9308833dc9e87938b8654b11f149917cfd"
        );
        let sums = std::str::from_utf8(AUTO_UPDATE_SUMS).unwrap();
        assert_eq!(sums.lines().count(), AUTO_UPDATE_FILES.len());
        for (name, bytes) in AUTO_UPDATE_FILES {
            assert!(
                sums.lines()
                    .any(|line| line == format!("{}  {name}", digest(bytes))),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn auto_updates_installed_replies_preserve_flow_projection() {
        for (name, bytes, expected_count) in [
            ("inventory.json", AUTO_UPDATE_FILES[1].1, 28),
            ("switch.json", AUTO_UPDATE_FILES[2].1, 13),
        ] {
            let records: Vec<Value> = serde_json::from_slice(bytes).unwrap();
            let mut count = 0;
            for record in records {
                let request: Value =
                    serde_json::from_str(record["request_bytes"].as_str().unwrap()).unwrap();
                if request["method"] != INSTALLED_OP {
                    continue;
                }
                count += 1;
                let case = record["case"].as_str().unwrap();
                assert_eq!(record["outcome"], "response", "{name}: {case}");
                let raw_reply = record["reply_bytes"].as_str().unwrap();
                let reply: Value = serde_json::from_str(raw_reply).unwrap();
                let result = reply["result"].clone();
                let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
                let consumer = CatalogConsumer::new(
                    Arc::new(RawListingWire(raw_reply.as_bytes().to_vec())),
                    BlobCache::new(root.path().join("blobs")),
                );
                consumer
                    .read_installed_flows()
                    .await
                    .unwrap_or_else(|error| panic!("{name}: {case}: {error:?}"));
                let actual = consumer.installed_flows();
                // These recordings contain no flow rows; plugins and skills must not appear.
                assert!(actual.is_empty(), "{name}: {case}");
                let mut without_auto = result;
                without_auto.as_object_mut().unwrap().remove("auto_updates");
                for package in without_auto["packages"].as_array_mut().unwrap() {
                    package
                        .as_object_mut()
                        .unwrap()
                        .remove("updated_automatically");
                    if let Some(update) = package.get_mut("update").and_then(Value::as_object_mut) {
                        update.remove("automatic");
                        update.remove("manual_reason");
                        update.remove("automatic_after_ms");
                    }
                }
                assert_eq!(actual, read_flows(without_auto).await, "{name}: {case}");
            }
            assert_eq!(count, expected_count, "{name} installed replies");
        }
    }

    struct RawListingWire(Vec<u8>);

    #[async_trait::async_trait]
    impl CatalogWire for RawListingWire {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
            assert_eq!(method, INSTALLED_OP);
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn dependency_update_rows_decode_and_do_not_change_active_flow() {
        let bytes = include_bytes!("../../../../test-vectors/entorhinal-reader-checks/dependency-updates-pretag/catalog-installed-v1-dependency-updates-pretag/dependency-updates.json");
        assert_eq!(
            digest(bytes),
            "5e5e1d63d8045b951d572ccae1a29a54b2a03b15e532efd4b2161c66473221be"
        );
        let rows: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        assert_eq!(rows.len(), 2);
        for row in &rows {
            let listing: Listing = decode_result(&result_bytes(row)).unwrap();
            assert_eq!(listing.packages.len(), 2);
            assert!(read_flows(row["reply"]["result"].clone()).await.is_empty());
        }
        let mut active = rows[0]["reply"]["result"].clone();
        let dependency = &mut active["packages"][0];
        assert_eq!(dependency["name"], "@example/flow-board");
        assert!(dependency.get("selected").is_none());
        assert_eq!(dependency["update"]["version"], "1.0.1");
        dependency["here"] = serde_json::json!("active");
        dependency["selected"] = serde_json::json!(false);
        let with_update = read_flows(active.clone()).await;
        assert_eq!(with_update.len(), 1);
        assert_eq!(with_update["@example/flow-board"].version, "1.0.0");
        active["packages"][0]
            .as_object_mut()
            .unwrap()
            .remove("update");
        assert_eq!(with_update, read_flows(active).await);
    }

    const V16_README: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/README.md");
    const V16_SUMS: &str =
        include_str!("../../../../test-vectors/catalog-installed-v1.6/SHA256SUMS");
    const V16_APPROVAL_HERE: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/approval-here.json");
    const V16_EMPTY: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/empty.json");
    const V16_MEMORY_PROFILES: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/memory-profiles.json");
    const V16_MIXED: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/mixed.json");
    const V16_PREFRONTAL: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/prefrontal.json");
    const V16_R4: &[u8] = include_bytes!("../../../../test-vectors/catalog-installed-v1.6/r4.json");
    const V16_READINESS: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/readiness.json");
    const V16_STRUCTURE: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/structure.json");
    const V16_TITLES: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/titles.json");
    const V16_WATCH: &[u8] =
        include_bytes!("../../../../test-vectors/catalog-installed-v1.6/watch.json");

    fn v16_files() -> Vec<(&'static str, &'static [u8])> {
        vec![
            ("README.md", V16_README),
            ("approval-here.json", V16_APPROVAL_HERE),
            ("empty.json", V16_EMPTY),
            ("memory-profiles.json", V16_MEMORY_PROFILES),
            ("mixed.json", V16_MIXED),
            ("prefrontal.json", V16_PREFRONTAL),
            ("r4.json", V16_R4),
            ("readiness.json", V16_READINESS),
            ("structure.json", V16_STRUCTURE),
            ("titles.json", V16_TITLES),
            ("watch.json", V16_WATCH),
        ]
    }

    #[test]
    fn installed_v16_vectors_match_pinned_sums() {
        let files = v16_files();
        let lines: Vec<_> = V16_SUMS.lines().collect();
        assert_eq!(lines.len(), files.len(), "SHA256SUMS line count");
        for (name, bytes) in &files {
            let expected = format!("{}  {name}", digest(bytes));
            assert!(
                lines.iter().any(|line| *line == expected),
                "{name} is not pinned"
            );
        }
    }

    fn result_bytes(record: &Value) -> Vec<u8> {
        serde_json::to_vec(&record["reply"]).unwrap()
    }

    /// Every `catalog.installed` record in the v1.6 samples decodes through
    /// the real `Listing` decoder. The samples carry members prefrontal never
    /// reads (`approval_here`, `selected`, `required_by`, `waiting_for`,
    /// `publisher`, `used_by`, `memory_profile`); serde ignores them, so
    /// their presence must not fail the decode.
    #[test]
    fn installed_v16_records_decode_through_listing_decoder() {
        let cases: Vec<(&str, &[u8], usize)> = vec![
            ("approval-here.json", V16_APPROVAL_HERE, 4),
            ("empty.json", V16_EMPTY, 1),
            ("memory-profiles.json", V16_MEMORY_PROFILES, 2),
            ("mixed.json", V16_MIXED, 1),
            ("prefrontal.json", V16_PREFRONTAL, 2),
            ("r4.json", V16_R4, 1),
            ("readiness.json", V16_READINESS, 7),
            ("structure.json", V16_STRUCTURE, 4),
            ("titles.json", V16_TITLES, 2),
        ];
        for (name, bytes, records) in cases {
            let parsed: Value = serde_json::from_slice(bytes).unwrap();
            let records_list = parsed.as_array().unwrap();
            assert_eq!(records_list.len(), records, "{name} record count");
            let mut saw_unknown_member = false;
            for record in records_list {
                assert_eq!(record["op"], "catalog.installed", "{name}");
                let packages = record["reply"]["result"]["packages"].as_array().unwrap();
                for package in packages {
                    if package.get("used_by").is_some()
                        || package.get("publisher").is_some()
                        || package.get("approval_here").is_some()
                        || package.get("selected").is_some()
                        || package.get("required_by").is_some()
                        || package.get("waiting_for").is_some()
                        || package.get("memory_profile").is_some()
                    {
                        saw_unknown_member = true;
                    }
                }
                let listing: Listing = decode_result(&result_bytes(record)).unwrap();
                assert_eq!(
                    listing.packages.len(),
                    packages.len(),
                    "{name} package count"
                );
            }
            assert!(
                saw_unknown_member || name == "empty.json",
                "{name} carries no ignored member"
            );
        }
        // `titles.json` keeps the one package title the decoder owns; the
        // other rows omit it.
        let parsed: Value = serde_json::from_slice(V16_TITLES).unwrap();
        let listing: Listing =
            decode_result(&result_bytes(&parsed.as_array().unwrap()[0])).unwrap();
        assert_eq!(listing.packages[0].title.as_deref(), Some("Tidy the board"));
        assert!(listing.packages[1].title.is_none());
        // `watch.json` is the `catalog.installed_watch` stream, not a
        // `catalog.installed` reply, so it is pinned as data and never enters
        // the `Listing` decoder.
        let parsed: Value = serde_json::from_slice(V16_WATCH).unwrap();
        let records = parsed.as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["op"], "catalog.installed_watch");
        assert!(records[0]["frames"].as_array().is_some());
    }

    struct ListingWire(Value);

    #[async_trait::async_trait]
    impl CatalogWire for ListingWire {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
            assert_eq!(method, INSTALLED_OP);
            Ok(serde_json::to_vec(&serde_json::json!({"result": self.0})).unwrap())
        }
    }

    async fn read_flows(packages: Value) -> std::sync::Arc<InstalledFlows> {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let consumer = CatalogConsumer::new(
            std::sync::Arc::new(ListingWire(packages)),
            BlobCache::new(root.path().join("blobs")),
        );
        consumer.read_installed_flows().await.unwrap();
        consumer.installed_flows()
    }

    /// No head plan lists a package that only an ability brings, so installing it
    /// has to reopen the waiting row by itself, and only once.
    #[tokio::test]
    async fn an_ability_flow_is_asked_for_again_once_when_its_package_arrives() {
        struct Wire(std::sync::Mutex<Vec<Value>>);

        #[async_trait::async_trait]
        impl CatalogWire for Wire {
            async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
                assert_eq!(method, INSTALLED_OP);
                let packages = self.0.lock().unwrap().clone();
                Ok(serde_json::to_vec(&json!({"result":{"packages":packages}})).unwrap())
            }
        }

        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "installed-ability-flow",
                root.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let set_waiting = || {
            store
                .with_board_write_for_test(|c| {
                    c.execute_batch(
                        "INSERT OR REPLACE INTO agent_ability_flow
                           VALUES ('agent','@example/flow-watch','@example/ability-watch');
                         INSERT OR REPLACE INTO agent_catalog_flow_desired
                           (agent_id,package,desired,generation,answered,attempt,last_state)
                           VALUES ('agent','@example/flow-watch','absent',1,1,1,'not_installed');",
                    )
                })
                .unwrap()
        };
        let reopened = || {
            store
                .with_board_write_for_test(|c| {
                    c.query_row(
                        "SELECT NOT answered FROM agent_catalog_flow_desired WHERE agent_id='agent'",
                        [],
                        |r| r.get::<_, bool>(0),
                    )
                })
                .unwrap()
        };
        set_waiting();
        let wire = Arc::new(Wire(std::sync::Mutex::default()));
        let consumer =
            CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
        consumer.attach_install_store(Arc::clone(&store));
        consumer.read_installed_flows().await.unwrap();
        assert!(!reopened());

        *wire.0.lock().unwrap() = vec![json!({"name":"@example/flow-watch","version":"1.0.0",
            "kind":"flow","here":"active"})];
        consumer.read_installed_flows().await.unwrap();
        assert!(reopened());

        set_waiting();
        consumer.read_installed_flows().await.unwrap();
        assert!(!reopened(), "an unchanged list must not send again");
    }

    /// Modelled on `structure.json`'s duplicate `@cortexkit/b-shared` rows:
    /// the old active copy carries `pinned: false` while the selected version
    /// carries `pinned: true`. Among active rows the selected one wins
    /// whichever order the rows arrive in. With the old last-wins collect,
    /// the `pinned: false` last order keeps the stale 1.0.0 copy.
    #[tokio::test]
    async fn selected_active_row_wins_over_unpinned_active_copy() {
        let stale = serde_json::json!({
            "name": "@cortexkit/flow", "version": "1.0.0", "kind": "flow",
            "here": "active", "pinned": false,
        });
        let selected = serde_json::json!({
            "name": "@cortexkit/flow", "version": "2.0.0", "kind": "flow",
            "here": "active", "pinned": true, "selected": true,
        });
        for packages in [
            serde_json::json!({"packages": [stale.clone(), selected.clone()]}),
            serde_json::json!({"packages": [selected.clone(), stale.clone()]}),
        ] {
            let active = read_flows(packages).await;
            assert_eq!(active.len(), 1);
            assert_eq!(active["@cortexkit/flow"].version, "2.0.0");
        }
    }

    /// While the selected version waits it never replaces the running copy
    /// on the configuration page. `prefrontal.json`'s first record pairs the
    /// running 1.0.0 flow (`active`, `pinned: false`) with its selected 2.0.0
    /// update (`waiting`, `pinned: true`); the page still lists 1.0.0 until
    /// the second record activates 2.0.0.
    #[tokio::test]
    async fn waiting_selected_row_does_not_replace_running_copy() {
        let parsed: Value = serde_json::from_slice(V16_PREFRONTAL).unwrap();
        let records = parsed.as_array().unwrap();
        assert_eq!(records.len(), 2);
        let first = read_flows(records[0]["reply"]["result"].clone()).await;
        assert_eq!(first.len(), 1);
        assert_eq!(first["@cortexkit/flow"].version, "1.0.0");
        let second = read_flows(records[1]["reply"]["result"].clone()).await;
        assert_eq!(second.len(), 1);
        assert_eq!(second["@cortexkit/flow"].version, "2.0.0");
    }
}
