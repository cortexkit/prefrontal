-- A persona that a person built on an installed one is saved again by itself
-- when that one gets a compatible update. The mark tells such a version from
-- one that a person saved. No version from before it was made by an update.
ALTER TABLE private_persona ADD COLUMN renewed INTEGER NOT NULL DEFAULT 0
  CHECK (renewed IN (0, 1));
