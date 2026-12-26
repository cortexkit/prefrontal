-- What tells that this computer numbers a shared room's events differently from
-- another one: {"first","last","difference"}. `first` and `last` are the hub
-- numbers of the first and of the last record that showed a new difference,
-- `difference` is the number here minus the number in that record. One column,
-- because each ALTER TABLE reads the whole schema again.
ALTER TABLE room_hub_subject ADD COLUMN numbering_json TEXT;
