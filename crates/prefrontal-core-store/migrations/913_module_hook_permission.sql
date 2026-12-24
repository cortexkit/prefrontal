-- What the person allowed a module that isn't CortexKit's own to do with chats.
-- Every `*_hooks` column holds a manifest's `hooks` list as it stood on the
-- card. A yes and a no each keep their own time, and one never changes the
-- other. `removed_hooks` is the list of a yes that the person took back: like a
-- no, it isn't asked about again. `card_id` and `card_hooks` are the open card.
-- `gone_since_ms` is when the module was first missing from the list of
-- installed modules; the row goes 30 days later.
CREATE TABLE module_hook_permission (
    module_id TEXT PRIMARY KEY NOT NULL,
    allowed_hooks TEXT,
    allowed_at_ms INTEGER,
    allowed_card_id TEXT,
    declined_hooks TEXT,
    declined_at_ms INTEGER,
    declined_card_id TEXT,
    removed_hooks TEXT,
    card_id TEXT,
    card_hooks TEXT,
    gone_since_ms INTEGER,
    CHECK ((allowed_hooks IS NULL) = (allowed_at_ms IS NULL)),
    CHECK ((declined_hooks IS NULL) = (declined_at_ms IS NULL)),
    CHECK ((card_id IS NULL) = (card_hooks IS NULL))
) WITHOUT ROWID;
-- A Fonso whose persona needs a module that the person hasn't allowed takes no
-- new turn. It uses the hold for refused deliveries, but a new plan doesn't end
-- it: only the plan that has the module again does.
ALTER TABLE runner_head_delivery_refusals ADD COLUMN module_hold TEXT;
DROP TRIGGER runner_head_host_refusal_release;
CREATE TRIGGER runner_head_host_refusal_release
AFTER UPDATE OF host_started_at_ms, refresh_generation ON runner_head_binding
WHEN (NEW.host_started_at_ms IS NOT OLD.host_started_at_ms
      OR NEW.refresh_generation IS NOT OLD.refresh_generation)
 AND EXISTS(SELECT 1 FROM runner_head_delivery_refusals
            WHERE agent_id=NEW.agent_id AND host_refused=1 AND module_hold IS NULL)
BEGIN
    UPDATE user_notice SET resolved_at=NEW.updated_at_ms,
        state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
        WHERE sender_kind='system' AND key='head-delivery-refusals:' || NEW.agent_id
          AND resolved_at IS NULL;
    DELETE FROM runner_head_delivery_refusals WHERE agent_id=NEW.agent_id;
END;
DROP TRIGGER runner_head_creating_refusal_release;
CREATE TRIGGER runner_head_creating_refusal_release
AFTER UPDATE OF plan_identity, project_root, model_json, host_started_at_ms, native_session, harness, runner_module ON runner_head_binding
WHEN (NEW.plan_identity IS NOT OLD.plan_identity OR NEW.project_root IS NOT OLD.project_root
      OR NEW.model_json IS NOT OLD.model_json OR NEW.host_started_at_ms IS NOT OLD.host_started_at_ms
      OR NEW.native_session IS NOT OLD.native_session OR NEW.harness IS NOT OLD.harness
      OR NEW.runner_module IS NOT OLD.runner_module)
 AND EXISTS(SELECT 1 FROM runner_head_delivery_refusals
            WHERE agent_id=NEW.agent_id AND creating_plan_identity IS NOT NULL AND module_hold IS NULL)
BEGIN
    UPDATE user_notice SET resolved_at=NEW.updated_at_ms,
        state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
        WHERE sender_kind='system' AND key='head-delivery-refusals:' || NEW.agent_id
          AND resolved_at IS NULL;
    DELETE FROM runner_head_delivery_refusals WHERE agent_id=NEW.agent_id;
END;
