use crate::inbox::SEND_STARTED;

fn sent_items() -> String {
    format!(
        "WITH sent_attempt AS MATERIALIZED (
           SELECT a.attempt_id,a.sending_at_ms FROM inbox_attempt a INDEXED BY inbox_attempt_recovery
           WHERE a.phase IN ('sending','settled','abandoned') AND a.created_at_ms>=?1 AND {SEND_STARTED}
         ), sent_item AS MATERIALIZED (
           SELECT m.item_id,a.sending_at_ms FROM sent_attempt a CROSS JOIN inbox_attempt_member m
             ON m.attempt_id=a.attempt_id WHERE m.kept=1
           UNION ALL
           SELECT n.item_id,a.sending_at_ms FROM sent_attempt a CROSS JOIN inbox_attempt_notice n
             ON n.attempt_id=a.attempt_id
         )"
    )
}

#[cfg(test)]
pub(crate) fn plan_variant(sql: &str) -> String {
    sql.replace("{sent}", &sent_items())
        .replace("{SEND_STARTED}", SEND_STARTED)
}

pub(super) fn source_queries() -> Vec<(&'static str, String)> {
    let sent = sent_items();
    vec![
        (
            "peer",
            format!(
                "{sent}, exposed(item_id) AS (
               SELECT item_id FROM sent_item
               UNION ALL
               SELECT h.item_id FROM fed_handoff h INDEXED BY fed_handoff_expiry
                WHERE h.state IN ('sent','accepted','readdressed','returned','expired')
                  AND h.sent_at_ms>=?1 AND h.family='peer'
               UNION ALL
               SELECT h.item_id FROM fed_handoff h INDEXED BY fed_handoff_expiry
                 CROSS JOIN bus_outbox o ON o.msg_id=h.delivery_id||':'||h.dest_box||':'||h.gen
                WHERE h.state='sent' AND h.sent_at_ms=0 AND h.family='peer'
                  AND o.created_at>=?1 AND o.stream_seq IS NOT 0
             )
             SELECT json_array(p.from_harness,p.from_session_id,p.send_id),NULL,p.created_at
               FROM exposed e CROSS JOIN inbox_peer_message m ON m.item_id=e.item_id
               CROSS JOIN peer_messages p ON p.id=m.message_id
              WHERE p.created_at>=?1 AND p.send_id IS NOT NULL
                AND p.from_harness IS NOT NULL AND p.from_session_id IS NOT NULL
             UNION ALL
             SELECT json_array(p.from_harness,p.from_session_id,p.send_id),NULL,p.created_at
               FROM peer_messages p INDEXED BY peer_messages_retention_idx
              WHERE COALESCE(p.discarded_at,p.delivered_at)>=?1 AND p.delivered_at IS NOT NULL
                AND p.created_at>=?1 AND p.send_id IS NOT NULL
                AND p.from_harness IS NOT NULL AND p.from_session_id IS NOT NULL"
            ),
        ),
        ("room", ROOM.to_owned()),
        ("hire", HIRE.to_owned()),
        ("launch", LAUNCH.to_owned()),
        ("say", SAY.to_owned()),
        (
            "sink",
            format!(
                "{sent}
             SELECT r.request_key,r.reply_json,r.at FROM (
               SELECT request_key,reply_json,created_at AS at FROM flow_sink_receipt
                 INDEXED BY flow_sink_receipt_created_at WHERE created_at>=?1
               UNION ALL
               SELECT request_key,reply_json,(SELECT migrated_at FROM flow_sink_receipt_epoch)
                 FROM flow_sink_receipt INDEXED BY flow_sink_receipt_created_at
                WHERE created_at IS NULL AND (SELECT migrated_at FROM flow_sink_receipt_epoch)>=?1
             ) r LEFT JOIN inbox_item i ON i.item_id=json_extract(r.reply_json,'$.fire_id')
             WHERE i.item_id IS NULL OR i.state IN ('landed','delivered_remote','unconfirmed')
                OR EXISTS (SELECT 1 FROM sent_item s WHERE s.item_id=i.item_id)"
            ),
        ),
        (
            "handoff",
            format!(
                "{sent}, sent_key AS MATERIALIZED (
               SELECT CASE WHEN i.family='peer_message' THEN substr(i.idempotency_key,14)
                           ELSE i.idempotency_key END AS delivery_id,s.sending_at_ms
                 FROM sent_item s CROSS JOIN inbox_item i ON i.item_id=s.item_id
                WHERE i.family IN ('handoff','peer_message','chat_message','voice_call')
             )
             SELECT h.delivery_id,NULL,s.sending_at_ms FROM sent_key s
             CROSS JOIN fed_handoff_received h ON h.delivery_id=s.delivery_id"
            ),
        ),
    ]
}

// Committed requests have an indexed finish time. A sending request is in the
// NULL slice of that index and still has the timestamp of its reserved post.
const ROOM: &str = "SELECT json_array(r.room_id,r.caller_key,r.send_id),
        json_object('roomId',r.room_id,'eventId',r.event_id,'state',r.outcome),r.finished_at
      FROM room_hub_request r INDEXED BY room_hub_request_finished_at
     WHERE r.finished_at>=?1 AND r.outcome='committed'
    UNION ALL
    SELECT json_array(r.room_id,r.caller_key,r.send_id),
        json_object('roomId',r.room_id,'eventId',r.event_id,'state',r.outcome),
        json_extract(p.payload_json,'$.created_at')
      FROM room_hub_request r INDEXED BY room_hub_request_finished_at
      CROSS JOIN room_hub_pending p ON p.room_id=r.room_id AND p.event_id=r.event_id
     WHERE r.finished_at IS NULL AND r.outcome='sending'
       AND p.local_seq>=?1 AND json_extract(p.payload_json,'$.created_at')>=?1";

// After freezing the inputs, the hire may send an identity request whose
// acknowledgement has not yet advanced the local checkpoint.
const HIRE: &str = "SELECT h.request_key,h.reply_json,h.created_at_ms FROM hire_requests h
    WHERE h.created_at_ms>=?1 AND (h.agent_id IS NOT NULL OR h.last_completed_step IN ('b','c','d','e','f')
      OR EXISTS(SELECT 1 FROM agent_identity_relay r WHERE r.request_key='hire:'||h.request_key))";

const LAUNCH: &str = "SELECT json_array(t.parent_session_id,t.launch_idempotency_key),NULL,t.time_created
      FROM manager_task t INDEXED BY manager_task_terminal_state_idx
     WHERE t.task_state IN ('completed','error','cancelled','interrupt')
       AND COALESCE(t.completed_at,t.time_updated)>=?1 AND t.time_created>=?1
       AND t.launch_idempotency_key IS NOT NULL AND t.parent_session_id IS NOT NULL
       AND (t.started_at IS NOT NULL OR t.first_started_at IS NOT NULL OR t.session_id IS NOT NULL)
    UNION ALL
    SELECT json_array(t.parent_session_id,t.launch_idempotency_key),NULL,t.time_created
      FROM manager_task t INDEXED BY manager_task_live_set_idx
     WHERE t.recovery_state!='terminal' AND t.task_state NOT IN ('completed','error','cancelled','interrupt')
       AND t.time_created>=?1 AND t.launch_idempotency_key IS NOT NULL AND t.parent_session_id IS NOT NULL
       AND (t.started_at IS NOT NULL OR t.first_started_at IS NOT NULL OR t.session_id IS NOT NULL
         OR t.task_state IN ('starting','running'))";

const SAY: &str = "SELECT call_id,reply_json,created_at FROM say_tool_reply
       INDEXED BY say_tool_reply_created_at WHERE created_at>=?1
    UNION ALL
    SELECT call_id,reply_json,(SELECT migrated_at FROM say_tool_reply_epoch) FROM say_tool_reply
       INDEXED BY say_tool_reply_created_at
     WHERE created_at IS NULL AND (SELECT migrated_at FROM say_tool_reply_epoch)>=?1";
