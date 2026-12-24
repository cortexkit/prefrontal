-- What a head that moved here by a cut had been told of each shared room on the
-- computer it came from: every post up to this hub sequence number. `catch_up`
-- is 1 until the later posts of this computer's copy have been queued for it.
CREATE TABLE room_hub_told (
  agent_id TEXT NOT NULL,
  room_id TEXT NOT NULL,
  hub_seq INTEGER NOT NULL CHECK (hub_seq >= 0),
  catch_up INTEGER NOT NULL CHECK (catch_up IN (0, 1)),
  PRIMARY KEY (agent_id, room_id)
) WITHOUT ROWID;
-- A head whose cut is installed here, until this computer first sees itself hold
-- the head. `left_generation` is the claim the old computer held at the cut.
CREATE TABLE room_hub_takeover (
  agent_id TEXT PRIMARY KEY NOT NULL,
  left_generation INTEGER NOT NULL
) WITHOUT ROWID;
