-- The changelog of a persona's last release, newest version first. A release
-- puts its own entries in front of these, so the file covers skipped versions.
ALTER TABLE private_persona_release_baseline ADD COLUMN changelog_json TEXT;
