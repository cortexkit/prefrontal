use super::*;

#[test]
fn tool_choice_travels_in_header_with_legacy_rows_unchanged() {
    let a = first_computer();
    a.sql("INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,tools_chosen)
           VALUES('head','@cortexkit/persona-swe-head',1,1,'person',0)");
    let (header, rows) = a.export(FIRST_CUT);
    assert_eq!(header.tools_chosen, Some(false));
    let row = rows
        .iter()
        .map(|frame| serde_json::from_slice::<Value>(frame).unwrap())
        .find(|frame| frame["table"] == "agent_configuration")
        .unwrap();
    assert!(row["row"]
        .as_object()
        .unwrap()
        .get("tools_chosen")
        .is_none());

    let mut legacy_header = serde_json::to_value(&header).unwrap();
    assert_eq!(
        legacy_header
            .as_object_mut()
            .unwrap()
            .remove("tools_chosen"),
        Some(json!(false))
    );
    let legacy_header: MoveHeader = serde_json::from_value(legacy_header).unwrap();
    for (name, header, expected) in [("b", header, Some(false)), ("c", legacy_header, None)] {
        let destination = computer(name);
        destination.receive(&(header, rows.clone()), "/arrived");
        let saved = destination
            .store
            .agent_configuration(HEAD)
            .unwrap()
            .unwrap();
        assert_eq!(saved.tools_chosen, expected);
        assert_eq!(saved.person_chose_tools(None, false), expected.is_none());
    }
}
