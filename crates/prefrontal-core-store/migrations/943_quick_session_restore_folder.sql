ALTER TABLE quick_sessions ADD COLUMN scope_epoch INTEGER NOT NULL DEFAULT 1 CHECK (scope_epoch >= 1);
ALTER TABLE quick_sessions ADD COLUMN restore_folder TEXT CHECK (restore_folder IN ('project', 'own'));

CREATE TRIGGER quick_session_scope_relocated AFTER UPDATE OF scope_epoch, restore_folder ON quick_sessions
WHEN OLD.scope_epoch <> NEW.scope_epoch OR OLD.restore_folder IS NOT NEW.restore_folder BEGIN
    UPDATE scope_input_revision SET revision=revision+1 WHERE singleton=1;
END;
