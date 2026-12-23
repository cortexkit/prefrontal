-- Where the inbox receipt prune resumes reading ended items, by
-- terminal_at_ms, kept across restarts so a start does not read every ended
-- item ever stored. Every ended item stamped before `floor` has been judged:
-- its receipts were deleted, or they are kept on purpose. NULL means no pass
-- has recorded a floor yet, so the next pass reads from the start.
--
-- `guard` is a stamp at or above any floor a pass may record before it next
-- raises `guard`. An item that ends, changes state or gains a receipt with a
-- stamp below `guard` has not been judged at that stamp: an agent move imports
-- ended items with the source computer's stamps, and an item can reach a
-- prunable state after its stamp was set. The triggers lower `floor` to that
-- stamp and bump `generation`, so a pass that read before the change cannot
-- record a floor past it: a pass records its floor only while `generation`
-- is unchanged.
CREATE TABLE inbox_receipt_prune_floor (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    floor INTEGER,
    guard INTEGER,
    generation INTEGER NOT NULL DEFAULT 0
);
INSERT INTO inbox_receipt_prune_floor(singleton) VALUES (1);
CREATE TRIGGER inbox_receipt_prune_floor_item_insert AFTER INSERT ON inbox_item
WHEN NEW.terminal_at_ms < (SELECT guard FROM inbox_receipt_prune_floor WHERE singleton = 1)
BEGIN
    UPDATE inbox_receipt_prune_floor
       SET floor = min(floor, NEW.terminal_at_ms), generation = generation + 1
     WHERE singleton = 1;
END;
CREATE TRIGGER inbox_receipt_prune_floor_item_update AFTER UPDATE OF terminal_at_ms, state ON inbox_item
WHEN NEW.terminal_at_ms < (SELECT guard FROM inbox_receipt_prune_floor WHERE singleton = 1)
BEGIN
    UPDATE inbox_receipt_prune_floor
       SET floor = min(floor, NEW.terminal_at_ms), generation = generation + 1
     WHERE singleton = 1;
END;
CREATE TRIGGER inbox_receipt_prune_floor_receipt_insert AFTER INSERT ON inbox_receipt
WHEN (SELECT terminal_at_ms FROM inbox_item WHERE item_id = NEW.item_id)
     < (SELECT guard FROM inbox_receipt_prune_floor WHERE singleton = 1)
BEGIN
    UPDATE inbox_receipt_prune_floor
       SET floor = min(floor, (SELECT terminal_at_ms FROM inbox_item WHERE item_id = NEW.item_id)),
           generation = generation + 1
     WHERE singleton = 1;
END;
