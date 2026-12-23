//! Remove the ledgers for Spec Campaigns V2 and Athena experiment campaigns.

#[cfg(test)]
mod tests {
    use crate::{dev_descriptor, AlfonsoCoreStore, ScratchDir};
    use rusqlite::Connection;

    const KEPT: &[&str] = &[
        "campaign",
        "campaign_approval_decision",
        "campaign_epoch",
        "campaign_fanout_plan",
        "campaign_fanout_send",
        "campaign_publication_intent",
        "campaign_report_manifest",
        "campaign_report_publication",
        "campaign_report_retained_index",
        "campaign_role_pin",
        "campaign_role_pin_contract_event",
        "campaign_round",
        "campaign_route_disposition",
        "campaign_spec_authorization",
    ];

    fn tables(conn: &Connection) -> rusqlite::Result<Vec<String>> {
        conn.prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")?
            .query_map([], |row| row.get(0))?
            .collect()
    }

    #[test]
    fn a_fresh_store_keeps_only_live_campaign_tables() {
        let scratch = ScratchDir::new("retired-campaign-tables-new");
        let descriptor = dev_descriptor(
            "retired-campaign-tables-new",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = AlfonsoCoreStore::open(&descriptor)
            .unwrap()
            .with_test_scratch(scratch);
        store
            .with_conn(|conn| {
                let actual = tables(conn)?
                    .into_iter()
                    .filter(|table| {
                        table == "campaign"
                            || table.starts_with("campaign_")
                            || table.starts_with("spec_v2_")
                    })
                    .collect::<Vec<_>>();
                assert_eq!(actual, KEPT);
                Ok(())
            })
            .unwrap();
    }
}
