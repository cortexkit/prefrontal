-- Core sends a head one prompt when a restart cut its turn off, but never for a
-- turn that ended before this computer first ran a core that does so. The time
-- this migration is recorded as applied is that moment, so it changes nothing else.
SELECT 1;
