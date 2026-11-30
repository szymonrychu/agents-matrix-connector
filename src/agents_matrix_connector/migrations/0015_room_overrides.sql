-- Per-room session overrides over the preset (S-128): applied only when a new session is created.
-- overrides_by is the last writer: agent (the admin relay) or user (the web listener).

ALTER TABLE room_settings
    ADD COLUMN overrides jsonb,
    ADD COLUMN overrides_by text,
    ADD CONSTRAINT room_settings_overrides_by_check CHECK (overrides_by IN ('user', 'agent')),
    ADD CONSTRAINT room_settings_overrides_pair_check
        CHECK ((overrides IS NULL) = (overrides_by IS NULL));
