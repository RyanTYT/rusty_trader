-- Notify the alert bot whenever a WARN or ERROR log row is written.
--
-- The bot LISTENs on "logs" and drains rows by id; the payload is only the new
-- id, so a missed notification is recovered by the bot's 30 s poll. The
-- trigger is filtered by level: the bot never consumes INFO/DEBUG va traffic.

CREATE OR REPLACE FUNCTION logs.notify_log() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('logs', NEW.id::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS logs_notify ON logs.logs;

CREATE TRIGGER logs_notify
    AFTER INSERT ON logs.logs
    FOR EACH ROW
    WHEN (NEW.level IN ('WARN', 'ERROR'))
    EXECUTE FUNCTION logs.notify_log();

-- Drain queries are `WHERE id > $cursor ORDER BY id`; the PK is (time, id), so
-- without this every poll scans the hypertable.
CREATE INDEX IF NOT EXISTS logs_id_idx ON logs.logs (id);
