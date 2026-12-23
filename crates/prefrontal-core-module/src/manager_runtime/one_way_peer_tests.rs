//! One-way peer message rendering: wakes, notices, and digests pin the
//! rendered read instruction, while one-way notices state that replies are
//! impossible.

use super::*;

#[test]
fn peer_one_way_rendering_covers_wakes_notices_and_digests() {
    for one_way in [false, true] {
        let message: PeerMessageRecord = serde_json::from_value(json!({
            "id": "pm_sentinel", "fromName": "SENTINEL", "fromSessionID": "health-sentinel",
            "fromHarness": "script", "toName": "ALF", "toSessionID": "ses_alf",
            "toHarness": "pi", "toDirectory": "/project", "body": "warning",
            "urgency": "high", "createdAt": 1000, "attempts": 0, "oneWay": one_way
        }))
        .unwrap();
        let notice = build_peer_message_notice(&message, 2000);
        let digest = build_peer_digest_notice(std::slice::from_ref(&message), 2000);
        for rendered in [&notice, &digest] {
            assert!(
                rendered.contains("peer_inbox(action=\"read\", pmid="),
                "{rendered}"
            );
        }
        let outputs = [
            (build_peer_message_prompt(&message, 2000), !one_way),
            (notice, false),
            (digest, false),
        ];
        for (rendered, has_reply_line) in outputs {
            assert_eq!(
                rendered.contains("Reply with peer_send(reply_to_pmid="),
                has_reply_line,
                "{rendered}"
            );
            assert_eq!(
                rendered.contains("One-way notice: replies aren't possible."),
                one_way,
                "{rendered}"
            );
        }
    }
}
