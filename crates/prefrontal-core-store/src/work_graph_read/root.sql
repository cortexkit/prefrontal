SELECT 'consult', consult_id, consult_kind, phase,
  CASE WHEN json_valid(prompt_json) THEN json_extract(prompt_json,'$.prompt') END,
  created_at, terminal_reason,
  CASE WHEN consult_kind='spec'
    THEN (SELECT spec_round_cap FROM campaign WHERE campaign_id=consult.consult_id) END
FROM consult WHERE consult_id=?1;
