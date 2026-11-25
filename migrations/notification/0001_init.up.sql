CREATE TABLE IF NOT EXISTS notifications (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    channel TEXT NOT NULL DEFAULT 'email',
    message TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'sent',
    source_event_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Kafka delivery is at-least-once; this makes "one event -> one notification"
-- idempotent under redelivery (INSERT ... ON CONFLICT DO NOTHING keyed on it).
CREATE UNIQUE INDEX IF NOT EXISTS idx_notifications_source_event
    ON notifications (source_event_id)
    WHERE source_event_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_notifications_user_time ON notifications (user_id, created_at DESC);
