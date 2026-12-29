SELECT 1 FROM consult c
 WHERE c.consult_id=?1 AND c.phase IN ('done','failed','superseded')
   AND c.updated_at<=?2 AND c.terminal_reason IS NOT 'partial'
   AND c.fire_state='ready' AND c.routing_wait_json IS NULL
   AND NOT EXISTS (SELECT 1 FROM consult parent WHERE parent.consult_id=c.parent_consult_id
        AND (parent.phase NOT IN ('done','failed','superseded') OR parent.terminal_reason='partial'))
   AND NOT EXISTS (SELECT 1 FROM consult child INDEXED BY idx_consult_parent_cascade
        WHERE child.parent_consult_id=c.consult_id AND child.phase NOT IN ('done','failed','superseded'))
   AND NOT EXISTS (SELECT 1 FROM campaign g WHERE g.campaign_id=c.consult_id
        AND (g.phase NOT IN ('done','failed','superseded') OR g.holding_reason IS NOT NULL
             OR g.terminal_outcome='partial'))
   AND NOT EXISTS (SELECT 1 FROM work_items w INDEXED BY work_items_campaign_parent_idx
        WHERE w.campaign_id=c.consult_id AND w.status NOT IN ('done','cancelled'))
   AND NOT EXISTS (SELECT 1 FROM campaign successor INDEXED BY idx_campaign_refired_from
        WHERE successor.refired_from=c.consult_id)
   -- A successor has a consult envelope before classification creates its campaign row.
   AND NOT EXISTS (SELECT 1 FROM consult successor INDEXED BY consult_live_refired_from_idx
        WHERE successor.phase NOT IN ('done','failed','superseded')
        AND json_extract(CASE WHEN json_valid(successor.prompt_json) THEN successor.prompt_json ELSE '{}' END,
                         '$.refiredFrom')=?1)
   AND NOT EXISTS (SELECT 1 FROM consult_pause p INDEXED BY consult_pause_open
        WHERE p.consult_id=c.consult_id AND p.resumed_at IS NULL)
   AND NOT EXISTS (SELECT 1 FROM ask_requests q INDEXED BY board_version_ask_owner_idx
        WHERE q.asker_session_id=c.consult_id AND q.consumed_at IS NULL AND q.canceled_at IS NULL)
   AND NOT EXISTS (SELECT 1 FROM llm_attempt a INDEXED BY idx_llm_attempt_consult_recovery
        WHERE a.consult_id=c.consult_id AND a.state IN ('prepared','sent','canceling'))
   AND NOT EXISTS (SELECT 1 FROM llm_attempt a INDEXED BY idx_llm_attempt_consult_recovery
        WHERE a.consult_id=c.consult_id AND a.state='dead' AND a.late_recovery_status='probing')
   AND NOT EXISTS (SELECT 1 FROM request_execution r INDEXED BY idx_request_execution_recovery
        WHERE r.consult_id=c.consult_id AND r.state='pending')
   AND NOT EXISTS (SELECT 1 FROM effect_intent e WHERE e.effect_id IN
        ('notify-consult-'||c.consult_id, 'notify-consult-'||c.consult_id||'-publication-restored')
        AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run'))
   AND NOT EXISTS (SELECT 1 FROM inbox_item i INDEXED BY inbox_item_source_key
        WHERE json_extract(i.source_json,'$.key')='notify-consult-'||c.consult_id
        AND i.state NOT IN ('landed','retired','delivered_remote'))
   -- Native notices store an owner ID rather than an effect key. Search only the
   -- indexed open states, not the history of already settled deliveries.
   AND NOT EXISTS (SELECT 1 FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
        WHERE i.state IN ('pending','in_flight','unconfirmed')
        AND i.target_kind IN ('head','worker')
        AND i.principal='core' AND i.delegated_source IN ('consult_completion','campaign_notice','spec_caller_notice')
        AND i.created_at_ms>=c.created_at
        AND (json_extract(i.source_json,'$.consult_id')=c.consult_id
             OR json_extract(i.source_json,'$.campaign_id')=c.consult_id
             OR json_extract(i.source_json,'$.payload.campaign_id')=c.consult_id))
   AND NOT EXISTS (SELECT 1 FROM fed_handoff h INDEXED BY fed_handoff_expiry
        CROSS JOIN inbox_item i ON i.item_id=h.item_id
        WHERE h.state='sent' AND h.sent_at_ms>=c.created_at
        AND i.principal='core' AND i.delegated_source IN ('consult_completion','campaign_notice','spec_caller_notice')
        AND (json_extract(i.source_json,'$.consult_id')=c.consult_id
             OR json_extract(i.source_json,'$.campaign_id')=c.consult_id
             OR json_extract(i.source_json,'$.payload.campaign_id')=c.consult_id))
