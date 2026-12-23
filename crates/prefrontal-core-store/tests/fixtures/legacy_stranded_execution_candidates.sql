SELECT t.background_task_id,t.row_version,t.task_state,t.status_snapshot,
                        MAX(t.time_updated,COALESCE(heartbeat.time_updated,t.time_updated)),
                        (
                          EXISTS(SELECT 1 FROM manager_task_result result
                                 WHERE result.background_task_id=t.background_task_id
                                    AND result.snapshotted_at >= COALESCE(t.started_at,t.time_created)
                                    AND instr(result.result_text,'<alfonso_background_result>') > 0
                                    AND instr(result.result_text,'</alfonso_background_result>') > 0
                                    AND CASE WHEN json_valid(trim(substr(result.result_text,
                                      instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                                      instr(result.result_text,'</alfonso_background_result>') - instr(result.result_text,'<alfonso_background_result>') - length('<alfonso_background_result>'))))
                                      THEN json_extract(trim(substr(result.result_text,
                                      instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                                      instr(result.result_text,'</alfonso_background_result>') - instr(result.result_text,'<alfonso_background_result>') - length('<alfonso_background_result>'))), '$.status') = 'completed'
                                      ELSE 0 END)
                          OR EXISTS(
                            SELECT 1 FROM delivery_snapshot snapshot
                            WHERE snapshot.work_item_id=x.work_item_id
                              AND snapshot.execution_generation=COALESCE(intent.ordinal,1)
                              AND snapshot.built_at_ms>=x.created_at
                               AND snapshot.built_at_ms>=COALESCE(t.started_at,t.time_created)
                          )
                        ) AS has_delivery
                  FROM work_item_executions x INDEXED BY work_item_executions_reviewable_idx
                  JOIN work_items item ON item.id=x.work_item_id
                  JOIN manager_task t ON t.background_task_id=x.background_task_id
                  LEFT JOIN manager_task_run_heartbeat heartbeat ON heartbeat.background_task_id=t.background_task_id
                 LEFT JOIN work_dispatch_intent intent ON intent.bg_task_id=x.background_task_id
                  WHERE x.terminal_state IS NULL
                    AND x.adoption_state IS NULL
                    AND item.status NOT IN ('done','cancelled')
                    AND (
                      NOT (COALESCE(t.task_state,'') IN ('completed','error','cancelled','interrupt')
                        AND t.status_snapshot IN ('completed','error','cancelled','interrupt'))
                      OR (t.finalized_at IS NOT NULL AND t.task_state='completed'
                        AND t.status_snapshot='completed' AND t.finalized_at>=?4 AND has_delivery
                        AND COALESCE(t.parent_session_id,'')!=''
                        AND NOT EXISTS(SELECT 1 FROM manager_session_deleted_tombstone tombstone
                          WHERE tombstone.session_id=t.parent_session_id)
                        AND NOT EXISTS(SELECT 1 FROM effect_intent notice
                          WHERE notice.effect_id='notify-' || t.background_task_id || '-r' || COALESCE(t.started_at,t.time_created))
                        AND NOT EXISTS(SELECT 1 FROM effect_intent notice
                          WHERE notice.task_id=t.background_task_id AND notice.effect_type='notify_parent'
                            AND notice.created_at>=COALESCE(t.started_at,t.time_created))
                        -- Completion notices are inbox items now, keyed by the run.
                        AND NOT EXISTS(SELECT 1 FROM inbox_item notice
                          WHERE notice.principal='core' AND notice.delegated_source='worker_completion'
                            AND notice.idempotency_key='worker_completion:' || t.background_task_id
                              || ':' || COALESCE(t.started_at,t.time_created)))
                    )
                   AND (
                     COALESCE(t.task_state,'') IN ('completed','error','cancelled','interrupt')
                     OR t.status_snapshot IN ('completed','error','cancelled','interrupt')
                     OR (
                       (
                         EXISTS(SELECT 1 FROM manager_task_result result
                                WHERE result.background_task_id=t.background_task_id
                                    AND result.snapshotted_at >= COALESCE(t.started_at,t.time_created)
                                    AND instr(result.result_text,'<alfonso_background_result>') > 0
                                    AND instr(result.result_text,'</alfonso_background_result>') > 0
                                    AND CASE WHEN json_valid(trim(substr(result.result_text,
                                      instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                                      instr(result.result_text,'</alfonso_background_result>') - instr(result.result_text,'<alfonso_background_result>') - length('<alfonso_background_result>'))))
                                      THEN json_extract(trim(substr(result.result_text,
                                      instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                                      instr(result.result_text,'</alfonso_background_result>') - instr(result.result_text,'<alfonso_background_result>') - length('<alfonso_background_result>'))), '$.status') = 'completed'
                                      ELSE 0 END)
                         OR EXISTS(
                           SELECT 1 FROM delivery_snapshot snapshot
                           WHERE snapshot.work_item_id=x.work_item_id
                             AND snapshot.execution_generation=COALESCE(intent.ordinal,1)
                             AND snapshot.built_at_ms>=x.created_at
                               AND snapshot.built_at_ms>=COALESCE(t.started_at,t.time_created)
                         )
                       )
                        AND MAX(
                          t.time_updated,
                          COALESCE(heartbeat.time_updated,t.time_updated),
                         COALESCE((SELECT MAX(result.snapshotted_at)
                                   FROM manager_task_result result
                                   WHERE result.background_task_id=t.background_task_id
                                    AND result.snapshotted_at >= COALESCE(t.started_at,t.time_created)
                                    AND instr(result.result_text,'<alfonso_background_result>') > 0
                                    AND instr(result.result_text,'</alfonso_background_result>') > 0
                                    AND CASE WHEN json_valid(trim(substr(result.result_text,
                                      instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                                      instr(result.result_text,'</alfonso_background_result>') - instr(result.result_text,'<alfonso_background_result>') - length('<alfonso_background_result>'))))
                                      THEN json_extract(trim(substr(result.result_text,
                                      instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                                      instr(result.result_text,'</alfonso_background_result>') - instr(result.result_text,'<alfonso_background_result>') - length('<alfonso_background_result>'))), '$.status') = 'completed'
                                      ELSE 0 END),-1),
                         COALESCE((SELECT MAX(snapshot.built_at_ms) FROM delivery_snapshot snapshot
                                   WHERE snapshot.work_item_id=x.work_item_id
                                     AND snapshot.execution_generation=COALESCE(intent.ordinal,1)
                                     AND snapshot.built_at_ms>=x.created_at
                               AND snapshot.built_at_ms>=COALESCE(t.started_at,t.time_created)),-1)
                       )<=?1
                     )
                   )
                   AND (?3 IS NULL OR t.background_task_id > ?3)
                 ORDER BY t.background_task_id ASC
                 LIMIT ?2
