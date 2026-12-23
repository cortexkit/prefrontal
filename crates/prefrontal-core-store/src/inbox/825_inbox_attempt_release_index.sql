-- Build after startup so opening the store does not scan delivery history.
CREATE INDEX IF NOT EXISTS inbox_attempt_release ON inbox_attempt(release_id)
WHERE release_id IS NOT NULL;
