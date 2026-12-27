ALTER TABLE user_notice ADD COLUMN words_json TEXT;
ALTER TABLE runner_head_delivery_refusals ADD COLUMN notice_error TEXT;
ALTER TABLE runner_head_delivery_refusals ADD COLUMN notice_account_codes TEXT;
