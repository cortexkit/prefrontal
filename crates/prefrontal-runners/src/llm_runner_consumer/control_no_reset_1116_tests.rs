// Exact Broca serializer captures, verified against SHA256SUMS
// a57cb7d23cd38a61d5b71ced79514f7eecb4d0842522fdb164c07e5ff85819b4.

#[cfg(test)]
use super::*;

pub const CAPTURES: &[(&str, &str, &str)] = &[
    (
        "00-run_started.json",
        r#"{"kind":"control","cursor":{"wal_seq":3,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"79eb802db39e49e0"},"unit":{"type":"run_started","run_id":"r1"},"seq":1,"event":{"type":"run_started","run_id":"r1"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":3,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"a22ac870cac08d2a"},"unit":{"type":"run_started","run_id":"r1"},"seq":1,"event":{"type":"run_started","run_id":"r1"}}"#,
    ),
    (
        "01-message_boundary.json",
        r#"{"kind":"control","cursor":{"wal_seq":5,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"c89659c5a0fde643"},"unit":{"type":"message_boundary","mid":"g68dff1e5cd8700bb.5"},"seq":2,"event":{"type":"message_started","mid":"g68dff1e5cd8700bb.5"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":5,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"823ff6a4290992a5"},"unit":{"type":"message_boundary","mid":"ga85a52340188e2f9.5"},"seq":2,"event":{"type":"message_started","mid":"ga85a52340188e2f9.5"}}"#,
    ),
    (
        "02-message_boundary.json",
        r#"{"kind":"control","cursor":{"wal_seq":5,"sub_index":1,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"c89659c5a0fde643"},"unit":{"type":"message_boundary","mid":"g68dff1e5cd8700bb.5"},"seq":3,"event":{"type":"message_finished","mid":"g68dff1e5cd8700bb.5"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":5,"sub_index":1,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"823ff6a4290992a5"},"unit":{"type":"message_boundary","mid":"ga85a52340188e2f9.5"},"seq":3,"event":{"type":"message_finished","mid":"ga85a52340188e2f9.5"}}"#,
    ),
    (
        "03-step_started.json",
        r#"{"kind":"control","cursor":{"wal_seq":6,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"d47498935cdac706"},"unit":{"type":"step_started","step_id":1},"seq":4,"event":{"type":"message_started","mid":"g68dff1e5cd8700bb.6"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":6,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"69519c19eb6c3807"},"unit":{"type":"step_started","step_id":1},"seq":4,"event":{"type":"message_started","mid":"ga85a52340188e2f9.6"}}"#,
    ),
    (
        "04-assistant_message.json",
        r#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"b6ca0b9e86c0e348"},"unit":{"type":"assistant_message","message":{"message_id":"a1","content":[{"type":"tool_call","tool_call_id":"c1","tool_name":"read","input":{}}]}},"seq":5,"event":{"type":"message_finished","mid":"g68dff1e5cd8700bb.6"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"7e66666381988a1c"},"unit":{"type":"assistant_message","message":{"message_id":"a1","content":[{"type":"tool_call","tool_call_id":"c1","tool_name":"read","input":{}}]}},"seq":5,"event":{"type":"message_finished","mid":"ga85a52340188e2f9.6"}}"#,
    ),
    (
        "05-tool_call.json",
        r#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":1,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"b6ca0b9e86c0e348"},"unit":{"type":"tool_call","call":{"tool_call_id":"c1","tool_name":"read","input":{}}},"seq":6,"event":{"type":"display_reset"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":1,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"7e66666381988a1c"},"unit":{"type":"tool_call","call":{"tool_call_id":"c1","tool_name":"read","input":{}}},"seq":6}"#,
    ),
    (
        "06-step_finished.json",
        r#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":2,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"b6ca0b9e86c0e348"},"unit":{"type":"step_finished","step_id":1,"usage":{"input_tokens":100,"output_tokens":20},"finish_reason":"tool_calls"},"seq":7,"event":{"type":"display_reset"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":2,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"7e66666381988a1c"},"unit":{"type":"step_finished","step_id":1,"usage":{"input_tokens":100,"output_tokens":20},"finish_reason":"tool_calls"},"seq":7}"#,
    ),
    (
        "07-message_boundary.json",
        r#"{"kind":"control","cursor":{"wal_seq":10,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"e79185699a357d2f"},"unit":{"type":"message_boundary","mid":"g68dff1e5cd8700bb.10"},"seq":8,"event":{"type":"message_started","mid":"g68dff1e5cd8700bb.10"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":10,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"aee4b4c10818896b"},"unit":{"type":"message_boundary","mid":"ga85a52340188e2f9.10"},"seq":8,"event":{"type":"message_started","mid":"ga85a52340188e2f9.10"}}"#,
    ),
    (
        "08-message_boundary.json",
        r#"{"kind":"control","cursor":{"wal_seq":11,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"8853be33d05e1a4e"},"unit":{"type":"message_boundary","mid":"g68dff1e5cd8700bb.6"},"seq":9,"event":{"type":"tool_started","mid":"g68dff1e5cd8700bb.6","tool_call_id":"c1","name":"read","arguments":"{}","started_at":1794842926012,"call_key":"83de4e78da8c0c0a9c6ce25edee8349a:11"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":11,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"eb6641492716a6cd"},"unit":{"type":"message_boundary","mid":"ga85a52340188e2f9.6"},"seq":9,"event":{"type":"tool_started","mid":"ga85a52340188e2f9.6","tool_call_id":"c1","name":"read","arguments":"{}","started_at":1794845974914,"call_key":"74abfd6810632b97b9fea8218b49c9d6:11"}}"#,
    ),
    (
        "09-tool_result.json",
        r#"{"kind":"control","cursor":{"wal_seq":13,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"85676a8e29eec746"},"unit":{"type":"tool_result","result":{"tool_call_id":"c1","output":{"kind":"text","text":"file contents"},"is_error":false}},"seq":10,"event":{"type":"tool_finished","mid":"g68dff1e5cd8700bb.6","tool_call_id":"c1","outcome":"ok","output_bytes":13,"finished_at":1794842926013,"call_key":"83de4e78da8c0c0a9c6ce25edee8349a:11"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":13,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"00655f1ce9ddd96e"},"unit":{"type":"tool_result","result":{"tool_call_id":"c1","output":{"kind":"text","text":"file contents"},"is_error":false}},"seq":10,"event":{"type":"tool_finished","mid":"ga85a52340188e2f9.6","tool_call_id":"c1","outcome":"ok","output_bytes":13,"finished_at":1794845974919,"call_key":"74abfd6810632b97b9fea8218b49c9d6:11"}}"#,
    ),
    (
        "10-message_boundary.json",
        r#"{"kind":"control","cursor":{"wal_seq":16,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"a4e03ae83d8f76ee"},"unit":{"type":"message_boundary","mid":"g68dff1e5cd8700bb.10"},"seq":11,"event":{"type":"message_finished","mid":"g68dff1e5cd8700bb.10"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":16,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"77b52864c6cf58c0"},"unit":{"type":"message_boundary","mid":"ga85a52340188e2f9.10"},"seq":11,"event":{"type":"message_finished","mid":"ga85a52340188e2f9.10"}}"#,
    ),
    (
        "11-step_started.json",
        r#"{"kind":"control","cursor":{"wal_seq":17,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"694387f06d964fde"},"unit":{"type":"step_started","step_id":2},"seq":12,"event":{"type":"message_started","mid":"g68dff1e5cd8700bb.17"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":17,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"305c1a54e8cc3acb"},"unit":{"type":"step_started","step_id":2},"seq":12,"event":{"type":"message_started","mid":"ga85a52340188e2f9.17"}}"#,
    ),
    (
        "12-assistant_message.json",
        r#"{"kind":"control","cursor":{"wal_seq":19,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"61bc5121f658ce82"},"unit":{"type":"assistant_message","message":{"message_id":"a2","content":[{"type":"text","text":"done"}]}},"seq":13,"event":{"type":"message_finished","mid":"g68dff1e5cd8700bb.17"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":19,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"46bd30771dab5a59"},"unit":{"type":"assistant_message","message":{"message_id":"a2","content":[{"type":"text","text":"done"}]}},"seq":13,"event":{"type":"message_finished","mid":"ga85a52340188e2f9.17"}}"#,
    ),
    (
        "13-step_finished.json",
        r#"{"kind":"control","cursor":{"wal_seq":19,"sub_index":1,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"61bc5121f658ce82"},"unit":{"type":"step_finished","step_id":2,"usage":{"input_tokens":100,"output_tokens":20},"finish_reason":"stop"},"seq":14,"event":{"type":"display_reset"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":19,"sub_index":1,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"46bd30771dab5a59"},"unit":{"type":"step_finished","step_id":2,"usage":{"input_tokens":100,"output_tokens":20},"finish_reason":"stop"},"seq":14}"#,
    ),
    (
        "14-run_finished.json",
        r#"{"kind":"control","cursor":{"wal_seq":21,"sub_index":0,"incarnation":"1627927065a954bdeda485154aa8b83b","digest":"eeb6f01ddaa46037"},"unit":{"type":"run_finished","run_id":"r1","reason":"completed","usage":{"input_tokens":200,"output_tokens":40},"final_step_finish_reason":"stop","retries_used":0},"seq":15,"event":{"type":"run_finished","run_id":"r1","reason":"completed"}}"#,
        r#"{"kind":"control","cursor":{"wal_seq":21,"sub_index":0,"incarnation":"d199e592d0c80e6a235dd526c609d8b7","digest":"5415b378445ca812"},"unit":{"type":"run_finished","run_id":"r1","reason":"completed","usage":{"input_tokens":200,"output_tokens":40},"final_step_finish_reason":"stop","retries_used":0},"seq":15,"event":{"type":"run_finished","run_id":"r1","reason":"completed"}}"#,
    ),
];

#[cfg(test)]
fn check_frame(index: usize) {
    use cortexkit_role_llm_runner::{live::LiveEvent, subscribe::SubscribeEvent};

    let (name, before, after) = CAPTURES[index];
    let before_raw: Value = serde_json::from_str(before).unwrap();
    let after_raw: Value = serde_json::from_str(after).unwrap();
    let removes_reset = matches!(index, 5 | 6 | 13);
    let envelope: LlmRunnerSubscriptionEnvelope = serde_json::from_str(after).unwrap();
    assert_eq!(envelope.kind, "control", "{name}");
    assert_eq!(envelope.unit.as_ref(), Some(&after_raw["unit"]), "{name}");
    assert_eq!(envelope.event.is_none(), removes_reset, "{name}");
    assert_eq!(display_event_from_envelope(name, &envelope), None, "{name}");
    assert_eq!(
        control_unit_flushes_display(envelope.unit.as_ref().unwrap()),
        matches!(index, 4 | 6 | 12 | 13 | 14),
        "{name}"
    );

    // The runner-head reader flattens the envelope, then strictly decodes only
    // lifecycle events that are present. An absent event must stay absent.
    for bytes in [before, after] {
        let frame: SubscribeEvent = serde_json::from_str(bytes).unwrap();
        assert_eq!(frame.kind, "control", "{name}");
        assert!(frame.cursor.is_some(), "{name}");
        let event = frame.body.get("event");
        if let Some(event) = event {
            LiveEvent::decode_strict(event)
                .unwrap_or_else(|error| panic!("{name}: runner-head live decoder: {error}"));
        }
        assert_eq!(event.is_none(), bytes == after && removes_reset, "{name}");
    }

    for our_initiated in [false, true] {
        let mut previous = parse_subscription_event(name, before.as_bytes(), our_initiated)
            .unwrap_or_else(|error| panic!("{name}: before parser: {error}"));
        let current = parse_subscription_event(name, after.as_bytes(), our_initiated)
            .unwrap_or_else(|error| panic!("{name}: after parser: {error}"));
        assert_eq!(current.display, None, "{name}");
        assert_eq!(
            previous.display,
            removes_reset.then_some(LlmRunnerDisplayEvent::Reset),
            "{name}"
        );
        for (parsed, raw) in [(&previous, &before_raw), (&current, &after_raw)] {
            assert_eq!(
                parsed.cursor.as_ref().unwrap(),
                &serde_json::from_value::<LlmRunnerStreamCursor>(raw["cursor"].clone()).unwrap(),
                "{name}: preserve bound cursor"
            );
        }
        // Each capture is a fresh session, so cursor identity differs. All
        // control-derived results must otherwise agree without the reset.
        previous.cursor = current.cursor.clone();
        previous.display = None;
        assert_eq!(previous, current, "{name}, initiated={our_initiated}");
        assert_eq!(
            map_control_unit_to_canonical_events(name, &after_raw["unit"], our_initiated),
            current.events,
            "{name}: direct canonical decoder"
        );
        let activity = || CanonicalEvent::SessionActivity {
            session_id: name.into(),
        };
        let expected = match index {
            1 | 2 | 7 | 8 | 10 => vec![],
            5 => vec![CanonicalEvent::ToolCall {
                session_id: name.into(),
                name: "read".into(),
                input: json!({}),
                message_id: None,
                part_id: Some("c1".into()),
            }],
            14 => vec![
                CanonicalEvent::TurnEnded {
                    session_id: name.into(),
                    stop_reason: StopReason::Stop,
                },
                CanonicalEvent::SessionStatus {
                    session_id: name.into(),
                    status: CanonicalStatus::Idle,
                },
            ],
            _ => vec![activity()],
        };
        assert_eq!(
            current.events, expected,
            "{name}: expected canonical events"
        );
        assert_eq!(current.run_start, index == 0, "{name}");
        assert_eq!(current.step_started, matches!(index, 3 | 11), "{name}");
        assert_eq!(
            current.tool_result_id.as_deref(),
            (index == 9).then_some("c1"),
            "{name}"
        );
        assert_eq!(
            current.run_usage,
            (index == 14).then_some(BrocaUsage {
                input_tokens: 200,
                output_tokens: 40,
                ..Default::default()
            }),
            "{name}: terminal usage is counted once, not per step"
        );
        if matches!(index, 6 | 13) {
            assert_eq!(
                broca_usage_from_value(after_raw["unit"].get("usage")),
                Some(BrocaUsage {
                    input_tokens: 100,
                    output_tokens: 20,
                    ..Default::default()
                }),
                "{name}: step usage remains intact"
            );
        }
    }
}

macro_rules! captured_frame_test {
    ($test:ident, $index:expr) => {
        #[cfg(test)]
        #[test]
        fn $test() {
            check_frame($index);
        }
    };
}

captured_frame_test!(control_no_reset_1116_00_run_started, 0);
captured_frame_test!(control_no_reset_1116_01_message_boundary, 1);
captured_frame_test!(control_no_reset_1116_02_message_boundary, 2);
captured_frame_test!(control_no_reset_1116_03_step_started, 3);
captured_frame_test!(control_no_reset_1116_04_assistant_message, 4);
captured_frame_test!(control_no_reset_1116_05_tool_call, 5);
captured_frame_test!(control_no_reset_1116_06_step_finished, 6);
captured_frame_test!(control_no_reset_1116_07_message_boundary, 7);
captured_frame_test!(control_no_reset_1116_08_message_boundary, 8);
captured_frame_test!(control_no_reset_1116_09_tool_result, 9);
captured_frame_test!(control_no_reset_1116_10_message_boundary, 10);
captured_frame_test!(control_no_reset_1116_11_step_started, 11);
captured_frame_test!(control_no_reset_1116_12_assistant_message, 12);
captured_frame_test!(control_no_reset_1116_13_step_finished, 13);
captured_frame_test!(control_no_reset_1116_14_run_finished, 14);

#[cfg(test)]
const SHA256SUMS: &str = r#"c63543fec6cf2ec1ee748682d8db1a25441bc4284ee4a5e6bffd182e724673eb  after/00-run_started.json
efcaf3f87e99fafee89063407bd64c4a391deaa6af529890c3e76440c62e6031  after/01-message_boundary.json
3d7cbc89641a1f872bde50932daa072ce3ceb779ad6b2071f7960ade825018a9  after/02-message_boundary.json
394d67d74295d5fe8b40d17a2f94e24e4f252ccc88c42d3a7677321f97b6b218  after/03-step_started.json
9b52465baab6be075f2522245914994936a86a25efb308dece59b03b9b1fe97e  after/04-assistant_message.json
45a01fd7ff11439b60bc4ebb6648368d5ba7274d9972bdab0a797a6c64f8e6aa  after/05-tool_call.json
649e9fe08003650a127db162fca932038929d69a0e9e522c3e9b466a13276f89  after/06-step_finished.json
0395ce717915afca46228083c9c35f2f18aeac720733347e4f32d9cf4e6e1c7c  after/07-message_boundary.json
639d7afec5b96d5a0f7bdd86d50ed036438dfd722665f664cc7b68a26e2d2ac7  after/08-message_boundary.json
7928e01a5dc59198ec9291ce5000a29d107bfb23ce0d49368685a2f7d84a2722  after/09-tool_result.json
07c7c10201850d8b9bf9698ccde4f2ca85b6539db09f2ddc23a462d2ff816e77  after/10-message_boundary.json
82a9c3936a81ed038a3c089227cdb91a4fd24d745e3c2990c57c559ab02146b4  after/11-step_started.json
25a9f1174c2ead9b699f65451c4c8d0e8c130fe4980bd3ac39b41f60e3743f54  after/12-assistant_message.json
2f4582b13a91860a01ac96f23e9668f5d547c7b88a816e613feda74d6ff0e1b4  after/13-step_finished.json
e7f35c3e79bff78553856767acb729e9f32726eecfebe49906d683a4908d38c3  after/14-run_finished.json
71994e4682928bee0c9a602d7551a170c205860d1f4afbf8901354693b4052ef  before/00-run_started.json
0cc05065e0109b840841f0fe5c45a044f7f5338262c547207ec6443eeed702ee  before/01-message_boundary.json
a19a005a5afaed0b87de0cb9d1b39625576b7d0ac5cf62b9c5d8ff9de6f54b3c  before/02-message_boundary.json
9a570b0e3954857a4eccd3e0fda1c4cabc0911f6fde8237c4f46bb6f17380b94  before/03-step_started.json
8e5296861fa5fc29a7f0db47231be8eccce021a551ddf86f0803d7c3da77987e  before/04-assistant_message.json
5d30f0fa2f772b815387bc9d30f2aaa6db0c245ece2134ae5c72e92e2415c023  before/05-tool_call.json
0faf2d3946860d0e4b3ef97f377e750c2321046da47ee62bc1f64705987ee0f7  before/06-step_finished.json
8f8ae0a5c8894dcda4c12b2eac731c23cbc5d0d117d1347789e6b4e3f58c51a9  before/07-message_boundary.json
75f36c2358c7980dc2c4b4827729fabb623d88764c3eede2baf849190872687f  before/08-message_boundary.json
691228347b1fd306c6ded660bcef835d2a9740ae92289b7af3a28634846a2192  before/09-tool_result.json
4b18e1b2af39081099971ed9fe6eafa738484b9c9a4cdcbf5ff278ab1b046f1f  before/10-message_boundary.json
b6630a5986c885ef86cd6e308bbee2634a5fcb0c107c85479a609eae7e02b7bd  before/11-step_started.json
f8bb60723924e0c6e39fa6c8756e1d7fd95e570b20df35c619e8e6dc1e09b2cb  before/12-assistant_message.json
6ede521d41c1efb0f7b17e69e378c6e9e2226cf75f64b9490a260cbb6547b37d  before/13-step_finished.json
908b38663c29674e0eeb8041243c857d18aa76cc590a3e41ac6a71acf4b1bb55  before/14-run_finished.json
"#;

#[cfg(test)]
#[test]
fn control_no_reset_1116_embedded_captures_match_verified_checksums() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(SHA256SUMS.as_bytes())),
        "a57cb7d23cd38a61d5b71ced79514f7eecb4d0842522fdb164c07e5ff85819b4"
    );
    assert_eq!(SHA256SUMS.lines().count(), CAPTURES.len() * 2);
    for (name, before, after) in CAPTURES {
        for (directory, bytes) in [("before", before), ("after", after)] {
            let path = format!("{directory}/{name}");
            let expected = SHA256SUMS
                .lines()
                .find_map(|line| {
                    let (hash, file) = line.split_once("  ").unwrap();
                    (file == path).then_some(hash)
                })
                .unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes.as_bytes())),
                expected,
                "{path}"
            );
        }
    }
}
