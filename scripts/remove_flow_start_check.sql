-- Offline only, after stopping Controllers that use the pre-release start scheduler.
-- Run in a single transaction against the AgentFlow schema.
DROP INDEX IF EXISTS ix_start_due;
ALTER TABLE flows DROP COLUMN IF EXISTS start_check_at;
