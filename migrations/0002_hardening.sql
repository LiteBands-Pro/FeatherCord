-- Member overwrites now outlive membership, so leaving and rejoining cannot shed a restriction.
-- (On removal the application keeps only the deny bits.)
ALTER TABLE channel_overwrites
    DROP CONSTRAINT channel_overwrites_server_id_user_id_fkey,
    ADD CONSTRAINT channel_overwrites_user_id_fkey
        FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE;

-- Per-user storage accounting.
DROP INDEX attachments_uploader_idx;
CREATE INDEX attachments_uploader_idx ON attachments (uploader_id) INCLUDE (size_bytes);

CREATE INDEX storage_deletions_due_idx ON storage_deletions (queued_at);
