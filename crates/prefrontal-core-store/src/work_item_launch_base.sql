-- The branch that this item's work starts from and is merged into. A campaign keeps
-- it for all its slices; other items keep it in their own run defaults.
COALESCE(
  (SELECT NULLIF(c.integration_ref,'') FROM campaign c WHERE c.campaign_id=wi.campaign_id),
  CASE WHEN json_valid(wi.run_defaults_json) AND json_type(wi.run_defaults_json,'$.base')='text'
    THEN json_extract(wi.run_defaults_json,'$.base') END)
