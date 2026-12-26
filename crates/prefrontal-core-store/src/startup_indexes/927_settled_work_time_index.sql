-- Every settled work item by the time it settled, for the corrected ones among them.
-- `work_settlement_saga_integrated_time_idx` leaves out those not marked as integrated.
CREATE INDEX IF NOT EXISTS work_settlement_saga_settled_time_idx
    ON work_settlement_saga(created_at DESC, item_id DESC)
    WHERE outcome = 'settled';
