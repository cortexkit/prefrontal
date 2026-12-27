#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    fn titles() -> impl Iterator<Item = (&'static str, &'static str)> {
        crate::operations::published()
            .filter_map(|row| row.shown.as_ref().map(|shown| (row.name, shown.title)))
    }

    #[test]
    fn titles_are_1_to_40_characters_and_not_placeholders() {
        for (name, title) in titles() {
            assert!(
                (1..=40).contains(&title.chars().count()),
                "title for {name} must be 1–40 characters"
            );
        }

        let unfinished: Vec<_> = titles()
            .filter_map(|(name, title)| (title == "TODO(ALF)").then_some(name))
            .collect();
        assert!(
            unfinished.is_empty(),
            "titles still missing: {unfinished:?}"
        );
    }

    #[test]
    fn built_manifest_serializes_operation_titles() {
        let expected: BTreeMap<_, _> = titles().collect();
        let printed: serde_json::Value =
            serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
                .unwrap();
        assert_eq!(
            printed["manifest"]["operation_titles"],
            serde_json::json!(expected)
        );
        // The desktop Settings page shows the module name under the readable display name.
        assert_eq!(printed["manifest"]["display_name"], "Agent Coordination");
        assert_eq!(printed["manifest"]["module_name"], "Prefrontal");
    }

    #[test]
    fn folder_browse_has_its_own_device_access_group_and_is_a_query() {
        let hello: serde_json::Value =
            serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
                .unwrap();
        let manifest = &hello["manifest"];
        assert_eq!(
            manifest["operation_titles"]["folder.browse"],
            "Browse folders"
        );
        let operations: Vec<_> = crate::served_operations()
            .into_iter()
            .filter(|op| op.name == "folder.browse")
            .collect();
        assert_eq!(operations.len(), 1);
        assert_eq!(
            operations[0].kind,
            subc_protocol::manifest::ManagementOperationKind::Query
        );
        let group = &manifest["operation_groups"]["folder_browse"];
        assert_eq!(group["title"], "Browse folders on this computer");
        assert_eq!(group["operations"], serde_json::json!(["folder.browse"]));
    }
}
