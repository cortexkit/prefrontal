use super::*;
use prefrontal_base::{catalog_generation::CatalogRefusal, knowhow::SearchPlan};

const SHARED: &str = "@cortexkit/ability-calendar";
const PLANNER: &str = "@acme/ability-planner";
const CALENDAR_ID: &str = "ability.cortexkit.calendar";
const PLANNER_ID: &str = "ability.acme.planner";
const INSTALLED_TEXT: &str = "# Sample ability\n\nNamespace: calendar\n\nOperations: sample.read\n";
const REQUEST: &str = include_str!(
    "../../../../test-vectors/cerebellum-ability-access-v1/management/guides.request.json"
);
const REPLY: &[u8] = include_bytes!(
    "../../../../test-vectors/cerebellum-ability-access-v1/management/guides.reply.json"
);

fn fixture() -> GuideRows {
    decode(REPLY).unwrap()
}

fn pin() -> CatalogPin {
    CatalogPin {
        name: PLANNER.into(),
        version: "1.0.0".into(),
        incarnation: None,
        kind: PackageKind::Ability,
        manifest_sha256: "b".repeat(64),
        archive_sha256: "a".repeat(64),
        publisher_fingerprint: String::new(),
        publisher: None,
        root: false,
        github: None,
    }
}

struct Member(&'static str);

#[async_trait::async_trait]
impl CatalogWire for Member {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(method, "catalog.read_member");
        assert_eq!(
            params,
            json!({"archive_sha256": "a".repeat(64), "path": "GUIDE.md"})
        );
        Ok(serde_json::to_vec(&json!({"result": {
            "bytes": STANDARD.encode(self.0), "total": self.0.len(), "offset": 0,
        }}))
        .unwrap())
    }
}

#[tokio::test]
async fn enabled_ability_guide_is_ranked_only_for_its_alfonso_and_removed_on_revoke() {
    let cache = GuideCache::default();
    assert_eq!(
        guide_request("agent"),
        serde_json::from_str::<Value>(REQUEST).unwrap()
    );
    let visible = cache
        .get("agent", guide_skills(fixture(), std::iter::empty(), None))
        .await;
    let listing = SearchPlan::from_entries(visible.to_vec(), "events").lexical_text();
    assert!(listing.contains("id=ability.cortexkit.calendar\ttitle=Calendar\t"));
    assert!(listing.contains("tools.calendar"));

    let empty = || async {
        let rows = decode(br#"{"result":{"guides":[]}}"#).unwrap();
        guide_skills(rows, std::iter::empty(), None).await
    };
    let hidden = cache.get("other-agent", empty()).await;
    assert!(SearchPlan::from_entries(hidden.to_vec(), CALENDAR_ID)
        .lexical_text()
        .is_empty());
    assert!(Arc::ptr_eq(&cache.get("agent", empty()).await, &visible));
    cache.invalidate("agent");
    assert!(cache.get("agent", empty()).await.is_empty());
}

#[tokio::test]
async fn built_in_ability_guide_uses_the_complete_inline_text() {
    let wire: Value = serde_json::from_slice(REPLY).unwrap();
    let expected = &wire["result"]["guides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["ability"] == SHARED)
        .unwrap()["guide"]["text"];
    let guides = guide_skills(fixture(), std::iter::empty(), None).await;
    let guide = guides.iter().find(|guide| guide.id == CALENDAR_ID).unwrap();
    assert_eq!(expected.as_str(), Some(guide.body.as_str()));
    assert!(guide.body.contains("tools.calendar.events_list"));
}

#[tokio::test]
async fn installed_ability_guide_uses_the_pinned_archive_path_and_digest() {
    let guides = guide_skills(
        fixture(),
        [&pin()].into_iter(),
        Some(&Member(INSTALLED_TEXT)),
    )
    .await;
    let planner = guides.iter().find(|guide| guide.id == PLANNER_ID).unwrap();
    assert_eq!(planner.title, "Package sample");
    assert_eq!(planner.body, INSTALLED_TEXT);
    assert!(planner.oneliner.contains("tools.calendar"));
    assert!(guides.iter().any(|guide| guide.id == CALENDAR_ID));
}

#[tokio::test]
async fn installed_ability_guide_with_a_sha_mismatch_is_not_listed() {
    let guides = guide_skills(
        fixture(),
        [&pin()].into_iter(),
        Some(&Member("# Wrong guide\n")),
    )
    .await;
    assert_eq!(
        guides
            .iter()
            .map(|guide| guide.id.as_str())
            .collect::<Vec<_>>(),
        [CALENDAR_ID]
    );
}

#[tokio::test]
async fn invalidation_discards_a_guide_read_started_before_the_change() {
    let cache = GuideCache::default();
    let stale = cache
        .get("agent", async {
            cache.invalidate("agent");
            guide_skills(fixture(), std::iter::empty(), None).await
        })
        .await;
    assert!(stale.is_empty());
}
