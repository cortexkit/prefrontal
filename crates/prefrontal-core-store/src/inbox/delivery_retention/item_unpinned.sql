-- Move membership freezes both item and receipt, and an unfinished
-- release/handoff still owns its links. An unread landed summary is not
-- held: this pass sees only items 30 days past landing, which no head acts on.
NOT EXISTS (SELECT 1 FROM agent_move_member m JOIN agent_move_freeze f USING(cut_id)
    WHERE m.table_name='inbox_item' AND m.row_key=json_array(i.item_id))
AND NOT EXISTS (SELECT 1 FROM inbox_receipt r WHERE r.item_id=i.item_id
    AND r.delegated_source IN ('room_post','room_lifecycle'))
AND NOT EXISTS (SELECT 1 FROM inbox_release_member m JOIN inbox_release r USING(release_id)
    WHERE m.item_id=i.item_id AND r.state IN ('pending','in_flight','unconfirmed'))
AND NOT EXISTS (SELECT 1 FROM fed_handoff h WHERE h.item_id=i.item_id AND h.state='sent')
AND NOT EXISTS (SELECT 1 FROM relay_late_intake r WHERE r.inbox_item_id=i.item_id AND r.body_cleared=0)

-- Peer sources: registry queue, open wake fires, and direct legacy delivery.
-- Deleting an expired item also discards its undelivered messages so startup
-- cannot adopt them again after losing the link.
AND NOT EXISTS (SELECT 1 FROM inbox_peer_message m JOIN agent_delivery d
    ON d.agent_id=m.recipient_agent_id AND d.delivery_id=m.message_id
    WHERE m.item_id=i.item_id AND d.state='accepted_queued' AND d.bounced_at_ms IS NULL)
AND NOT EXISTS (SELECT 1 FROM inbox_peer_message m JOIN wake_fire f
    ON f.agent_id=m.recipient_agent_id AND f.source_kind='peer_message' AND f.input_key=m.message_id
    LEFT JOIN effect_intent e ON e.effect_id=f.effect_id
    WHERE m.item_id=i.item_id AND f.superseded_at IS NULL
      AND ((f.effect_id IS NULL AND f.delivered_at IS NULL AND f.acked_at IS NULL)
        OR e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')))
AND NOT EXISTS (SELECT 1 FROM inbox_peer_message m JOIN peer_messages p
    ON p.id=m.message_id AND p.recipient_agent_id=m.recipient_agent_id
    WHERE m.item_id=i.item_id AND p.discarded_at IS NULL AND p.read_at IS NULL
      AND ((p.delivered_at IS NULL AND i.retired_reason IS NOT 'expired'
            AND NOT EXISTS (SELECT 1 FROM wake_fire f
            WHERE f.agent_id=p.recipient_agent_id AND f.source_kind='peer_message' AND f.input_key=p.id
              AND (f.delivered_at IS NOT NULL OR f.acked_at IS NOT NULL)))
        OR (p.delivered_at IS NOT NULL AND EXISTS (SELECT 1 FROM effect_intent e
            WHERE e.effect_id='peer-deliver-'||p.id
              AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')))))

-- Startup can report an orphaned phone delivery independently of receipt pruning.
AND NOT EXISTS (SELECT 1 FROM phone_message p WHERE i.family='user_message'
    AND p.effect_id=CAST(json_extract(i.source_json,'$.key') AS TEXT)
    AND (p.host_message_id IS NULL OR EXISTS (SELECT 1 FROM inbox_receipt r WHERE r.item_id=i.item_id)))
AND NOT EXISTS (SELECT 1 FROM phone_message p WHERE i.principal='user' AND i.delegated_source='user_message'
    AND p.session=CAST(json_extract(i.source_json,'$.session') AS TEXT)
    AND p.client_message_id=CAST(json_extract(i.source_json,'$.client_message_id') AS TEXT)
    AND EXISTS (SELECT 1 FROM inbox_receipt r WHERE r.item_id=i.item_id))

-- Unfinished effects can be linked directly, by source key, or in a legacy
-- ask notice's list of effect IDs. Startup can also adopt completed guidance
-- or consent effects when no other record accounts for their delivery.
AND NOT EXISTS (SELECT 1 FROM effect_intent e
    WHERE e.effect_id IN (i.legacy_effect_id, CAST(json_extract(i.source_json,'$.key') AS TEXT))
      AND (e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')
        OR (e.status='completed' AND (e.effect_id LIKE 'permission-unanswerable-%'
          OR (e.effect_id LIKE 'consent-notice-%' AND NOT EXISTS (SELECT 1 FROM ask_requests q
              WHERE q.request_id=substr(e.effect_id,16) AND q.consent_notified_at IS NOT NULL))))))
AND NOT EXISTS (SELECT 1 FROM inbox_legacy_effect l JOIN effect_intent e USING(effect_id)
    WHERE l.item_id=i.item_id
      AND (e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')
        OR (e.status='completed' AND (e.effect_id LIKE 'permission-unanswerable-%'
          OR (e.effect_id LIKE 'consent-notice-%' AND NOT EXISTS (SELECT 1 FROM ask_requests q
              WHERE q.request_id=substr(e.effect_id,16) AND q.consent_notified_at IS NOT NULL))))))
AND NOT EXISTS (SELECT 1 FROM ask_requests q
    WHERE q.request_id=CAST(json_extract(i.source_json,'$.key') AS TEXT)
      AND q.consumed_at IS NULL AND q.delivered_at IS NULL
      AND ((q.canceled_at IS NULL AND q.auto_proceeded_at IS NULL AND q.inbox_answer_retired_reason IS NULL
            AND i.family IN ('ask_wake','parent_question_reminder','user_clarification','user_answer','parent_answer_to_worker'))
        OR ((q.canceled_at IS NOT NULL OR q.auto_proceeded_at IS NOT NULL) AND q.inbox_resolution_retired_reason IS NULL
            AND i.family IN ('ask_auto_resolved','user_answer','parent_answer_to_worker'))))
AND NOT EXISTS (SELECT 1 FROM ask_requests q JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
    WHERE i.family IN ('ask_wake','parent_question_reminder') AND i.state='landed' AND i.landing_kind='body'
      AND q.request_id=CAST(json_extract(i.source_json,'$.key') AS TEXT)
      AND a.sending_at_ms IS NOT NULL AND json_extract(a.address_json,'$.session')=q.parent_session_id
      AND q.question<>'' AND instr(json_extract(i.notice_json,'$.content.text'),q.question)>0)
AND NOT EXISTS (SELECT 1 FROM json_each(i.source_json,'$.outbox_refs') r JOIN module_config c
    ON c.key=json_extract(r.value,'$.key')
    WHERE json_extract((c.value_json -> 'records') -> json_extract(r.value,'$.record'),'$.delivered')=0)
AND NOT EXISTS (SELECT 1 FROM tool_permission_notice p WHERE p.delivered=0
    AND p.elicitation_id=CAST(json_extract(i.source_json,'$.key') AS TEXT)
    AND p.purpose=CAST(json_extract(i.source_json,'$.permission_purpose') AS TEXT)
    AND p.round=COALESCE(json_extract(i.source_json,'$.permission_body.round'),0))
AND NOT EXISTS (SELECT 1 FROM json_each(i.source_json,'$.permission_receipts') r JOIN tool_permission_notice p
    ON p.elicitation_id=json_extract(r.value,'$.id') AND p.purpose=json_extract(r.value,'$.purpose')
       AND p.round=COALESCE(json_extract(r.value,'$.round'),0)
    WHERE p.delivered=0)

-- The first verification notice uses the campaign and revision as its key.
-- Later notices add a fingerprint of the verifier IDs and merge refs. Keep the
-- first notice to preserve that choice, and keep a later one only while it
-- still describes the current verifiers.
AND NOT EXISTS (SELECT 1 FROM campaign c JOIN work_graph_mint g
    ON g.campaign_id=c.campaign_id AND g.revision=c.spec_rounds_used
    WHERE i.family='spec_caller_notice' AND json_extract(i.source_json,'$.payload.kind')='spec_awaiting_verification'
      AND c.campaign_id=CAST(json_extract(i.source_json,'$.payload.campaign_id') AS TEXT)
      AND g.revision=json_extract(i.source_json,'$.payload.campaign_revision')
      AND EXISTS (SELECT 1 FROM work_items w WHERE w.campaign_id=g.campaign_id AND w.parent_id=g.epic_id
          AND w.type IN ('task','decision') AND w.requires_merged_ref=0 AND w.status='done')
      AND NOT EXISTS (SELECT 1 FROM work_items w WHERE w.campaign_id=g.campaign_id AND w.parent_id=g.epic_id
          AND w.type IN ('task','decision') AND w.requires_merged_ref=0 AND w.status<>'done')
      AND EXISTS (SELECT 1 FROM work_items w WHERE w.campaign_id=g.campaign_id AND w.parent_id=g.epic_id
          AND w.type IN ('task','decision') AND w.requires_merged_ref=1 AND w.status NOT IN ('done','cancelled'))
      AND (json_extract(i.source_json,'$.key')='notify-spec-awaiting-verification-v1-'||g.campaign_id||'-r'||g.revision
        OR ((SELECT count(*) FROM work_items w WHERE w.campaign_id=g.campaign_id AND w.parent_id=g.epic_id
              AND w.type IN ('task','decision') AND w.requires_merged_ref=1 AND w.status NOT IN ('done','cancelled'))
              =json_array_length(i.source_json,'$.payload.verify_leaves')
          AND NOT EXISTS (SELECT 1 FROM json_each(i.source_json,'$.payload.verify_leaves') leaf
            WHERE NOT EXISTS (SELECT 1 FROM work_items w WHERE w.id=CAST(json_extract(leaf.value,'$.id') AS TEXT)
              AND w.campaign_id=g.campaign_id AND w.parent_id=g.epic_id AND w.type IN ('task','decision')
              AND w.requires_merged_ref=1 AND w.status NOT IN ('done','cancelled')
              AND COALESCE((SELECT s.merged_ref FROM work_items s WHERE substr(w.campaign_role,-1)='v'
                   AND s.campaign_id=g.campaign_id AND s.parent_id=g.epic_id
                   AND s.campaign_role=substr(w.campaign_role,1,length(w.campaign_role)-1)),w.merged_ref,'')
                 =COALESCE(json_extract(leaf.value,'$.merged_ref'),''))))))

-- Keep the re-arm notices for an active revision so a slice list that was
-- already surfaced does not wake the owner again after receipt pruning.
AND NOT EXISTS (SELECT 1 FROM campaign c
    WHERE i.family='spec_caller_notice' AND json_extract(i.source_json,'$.payload.kind')='spec_awaiting_owner_rearm'
      AND c.campaign_id=CAST(json_extract(i.source_json,'$.payload.campaign_id') AS TEXT)
      AND c.phase IN ('dispatch','close')
      AND instr(json_extract(i.source_json,'$.key'),
          'notify-spec-awaiting-rearm-'||c.campaign_id||'-'||c.spec_rounds_used||'-')=1)

-- A checkout left behind after context overflow cannot be reclaimed until
-- enough time has passed since the notice landed. Both notice keys name the
-- worker run by its start time (or creation time if it never started).
AND NOT EXISTS (SELECT 1 FROM manager_task t WHERE i.principal='core'
    AND t.background_task_id=CAST(json_extract(i.source_json,'$.task_id') AS TEXT)
    AND t.terminal_reason='context_overflow_preservation_failed'
    AND t.worktree_reclaimed_at IS NULL AND t.worktree_json IS NOT NULL
    AND ((i.delegated_source='worker_completion'
          AND i.idempotency_key='worker_completion:'||t.background_task_id||':'||COALESCE(t.started_at,t.time_created))
      OR (i.delegated_source='worktree_retention_notice'
          AND i.idempotency_key='worktree_retention_notice:worktree-overflow-retained-'||t.background_task_id
              ||':run:'||COALESCE(t.started_at,t.time_created))))

-- If the record of which runner send started a live run or presented a result
-- is missing, worker recovery can reconstruct it from the landed inbox item.
AND NOT EXISTS (SELECT 1 FROM manager_task t JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
    WHERE i.target_kind='worker' AND i.state='landed' AND t.background_task_id=i.target_id
      AND t.finalized_at IS NULL AND t.recovery_state<>'terminal'
      AND COALESCE(t.task_state,'') NOT IN ('completed','error','cancelled','interrupt')
      AND a.adapter='broca' AND a.created_at_ms>=COALESCE(t.started_at,t.time_created)
      AND a.sending_at_ms>=COALESCE(t.started_at,t.time_created)
      AND json_extract(a.address_json,'$.session')=t.session_id)
