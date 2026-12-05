-- Relay: initial schema. Requires PostgreSQL 15+.
--
-- Conventions
--   * IDs are application-generated 64-bit snowflakes: 8 bytes, time-ordered,
--     so `ORDER BY id` is chronological. Serialised as strings in JSON.
--   * Permission sets are BIGINT bitfields (relay_protocol::permissions).
--   * sqlx runs each migration inside a transaction.

CREATE FUNCTION set_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

-- ── Users & sessions ────────────────────────────────────────────────
CREATE TABLE users (
    id            BIGINT PRIMARY KEY CHECK (id > 0),
    username      TEXT NOT NULL UNIQUE
                  CHECK (username ~ '^[a-z0-9_.]{2,32}$'),
    display_name  TEXT CHECK (char_length(display_name) BETWEEN 1 AND 64),
    email         TEXT NOT NULL CHECK (char_length(email) BETWEEN 3 AND 254),
    password_hash TEXT NOT NULL CHECK (password_hash LIKE '$argon2id$%'),
    avatar_key    TEXT,
    disabled_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX users_email_lower_key ON users (lower(email));

-- Durable preferences only. Live presence and typing state live in Redis.
CREATE TABLE user_settings (
    user_id          BIGINT PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    theme            TEXT     NOT NULL DEFAULT 'midnight' CHECK (theme IN ('midnight', 'amoled', 'daylight')),
    layout           TEXT     NOT NULL DEFAULT 'classic'  CHECK (layout IN ('classic', 'compact')),
    preferred_status SMALLINT NOT NULL DEFAULT 0 CHECK (preferred_status BETWEEN 0 AND 3), -- online, idle, dnd, invisible
    custom_status    TEXT     CHECK (char_length(custom_status) <= 128),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ── Friends & blocks ────────────────────────────────────────────────
-- One row per unordered pair; accepted_at NULL = request pending.
CREATE TABLE friendships (
    user_low     BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    user_high    BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    requested_by BIGINT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    accepted_at  TIMESTAMPTZ,
    PRIMARY KEY (user_low, user_high),
    CHECK (user_low < user_high),
    CHECK (requested_by IN (user_low, user_high))
);
CREATE INDEX friendships_high_idx ON friendships (user_high);

CREATE TABLE user_blocks (
    blocker_id BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    blocked_id BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (blocker_id, blocked_id),
    CHECK (blocker_id <> blocked_id)
);
CREATE INDEX user_blocks_blocked_idx ON user_blocks (blocked_id);

-- One row per issued refresh token. Rotation keeps family_id; presenting a
-- token that already has used_at set means theft, so revoke the whole family.
CREATE TABLE refresh_tokens (
    id         BIGINT PRIMARY KEY CHECK (id > 0),
    user_id    BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    family_id  BIGINT NOT NULL,
    token_hash BYTEA  NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
    user_agent TEXT CHECK (char_length(user_agent) <= 512),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    used_at    TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    CHECK (expires_at > created_at)
);
CREATE INDEX refresh_tokens_user_idx    ON refresh_tokens (user_id);
CREATE INDEX refresh_tokens_family_idx  ON refresh_tokens (family_id);
CREATE INDEX refresh_tokens_expires_idx ON refresh_tokens (expires_at);

-- ── Servers & membership ────────────────────────────────────────────
CREATE TABLE servers (
    id         BIGINT PRIMARY KEY CHECK (id > 0),
    owner_id   BIGINT NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    name       TEXT NOT NULL CHECK (char_length(name) BETWEEN 2 AND 100),
    icon_key   TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX servers_owner_idx ON servers (owner_id);

CREATE TABLE server_members (
    server_id BIGINT NOT NULL REFERENCES servers (id) ON DELETE CASCADE,
    user_id   BIGINT NOT NULL REFERENCES users (id)   ON DELETE CASCADE,
    nickname  TEXT CHECK (char_length(nickname) BETWEEN 1 AND 64),
    joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (server_id, user_id)
);
CREATE INDEX server_members_user_idx ON server_members (user_id);

-- The owner must be a member. Deferred so both rows can be inserted in one tx.
ALTER TABLE servers
    ADD CONSTRAINT servers_owner_is_member
    FOREIGN KEY (id, owner_id) REFERENCES server_members (server_id, user_id)
    DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE server_bans (
    server_id  BIGINT NOT NULL REFERENCES servers (id) ON DELETE CASCADE,
    user_id    BIGINT NOT NULL REFERENCES users (id)   ON DELETE CASCADE,
    banned_by  BIGINT REFERENCES users (id) ON DELETE SET NULL,
    reason     TEXT CHECK (char_length(reason) <= 512),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (server_id, user_id)
);
CREATE INDEX server_bans_user_idx ON server_bans (user_id);

CREATE TABLE invites (
    code       TEXT PRIMARY KEY CHECK (code ~ '^[A-Za-z0-9]{8,32}$'),
    server_id  BIGINT NOT NULL REFERENCES servers (id) ON DELETE CASCADE,
    created_by BIGINT REFERENCES users (id) ON DELETE SET NULL,
    max_uses   INTEGER CHECK (max_uses > 0),
    uses       INTEGER NOT NULL DEFAULT 0 CHECK (uses >= 0),
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (max_uses IS NULL OR uses <= max_uses)
);
CREATE INDEX invites_server_idx ON invites (server_id);

-- ── Roles ───────────────────────────────────────────────────────────
-- The @everyone role has id = server_id, applies implicitly to every member
-- and is therefore never stored in member_roles.
CREATE TABLE roles (
    id          BIGINT PRIMARY KEY CHECK (id > 0),
    server_id   BIGINT NOT NULL REFERENCES servers (id) ON DELETE CASCADE,
    name        TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 100),
    color       INTEGER CHECK (color BETWEEN 0 AND 16777215),
    position    INTEGER NOT NULL DEFAULT 0 CHECK (position >= 0),
    permissions BIGINT  NOT NULL DEFAULT 0 CHECK (permissions >= 0),
    hoist       BOOLEAN NOT NULL DEFAULT FALSE,
    mentionable BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (server_id, id),
    CHECK (id <> server_id OR position = 0)
);

CREATE TABLE member_roles (
    server_id BIGINT NOT NULL,
    user_id   BIGINT NOT NULL,
    role_id   BIGINT NOT NULL,
    PRIMARY KEY (server_id, user_id, role_id),
    -- Composite keys make cross-server role assignment impossible.
    FOREIGN KEY (server_id, user_id)
        REFERENCES server_members (server_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY (server_id, role_id)
        REFERENCES roles (server_id, id) ON DELETE CASCADE,
    CHECK (role_id <> server_id)
);
CREATE INDEX member_roles_role_idx ON member_roles (server_id, role_id);

-- ── Channels (guild channels and direct messages) ───────────────────────────────────────────────────────
CREATE TABLE channels (
    id           BIGINT PRIMARY KEY CHECK (id > 0),
    server_id    BIGINT   REFERENCES servers (id) ON DELETE CASCADE, -- NULL for DMs
    parent_id    BIGINT,
    kind         SMALLINT NOT NULL CHECK (kind BETWEEN 0 AND 4), -- 0 text, 1 voice, 2 category, 3 DM, 4 group DM
    owner_id     BIGINT   REFERENCES users (id) ON DELETE SET NULL, -- group DMs only
    name         TEXT     CHECK (char_length(name) BETWEEN 1 AND 100),
    topic        TEXT     CHECK (char_length(topic) <= 1024),
    position     INTEGER  NOT NULL DEFAULT 0 CHECK (position >= 0),
    slowmode_sec INTEGER  NOT NULL DEFAULT 0 CHECK (slowmode_sec BETWEEN 0 AND 21600),
    user_limit   SMALLINT CHECK (user_limit BETWEEN 1 AND 99),
    bitrate      INTEGER  CHECK (bitrate BETWEEN 8000 AND 384000),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (server_id, id),
    UNIQUE (id, kind),
    -- Guild channels have a server and a name; DMs have no server.
    CHECK ((kind IN (0, 1, 2)) = (server_id IS NOT NULL)),
    CHECK (server_id IS NULL OR name IS NOT NULL),
    CHECK (server_id IS NOT NULL OR parent_id IS NULL),
    CHECK (owner_id IS NULL OR kind = 4),
    FOREIGN KEY (server_id, parent_id)
        REFERENCES channels (server_id, id) ON DELETE SET NULL (parent_id),
    CHECK (parent_id IS NULL OR (parent_id <> id AND kind <> 2)),
    CHECK (kind = 1 OR (user_limit IS NULL AND bitrate IS NULL))
);
CREATE INDEX channels_server_idx ON channels (server_id, position, id);
CREATE INDEX channels_parent_idx ON channels (server_id, parent_id);

-- Participants of DM (3) and group DM (4) channels.
CREATE TABLE dm_recipients (
    channel_id BIGINT   NOT NULL,
    kind       SMALLINT NOT NULL CHECK (kind IN (3, 4)),
    user_id    BIGINT   NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    joined_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at  TIMESTAMPTZ, -- hidden from this user's list until a new message
    PRIMARY KEY (channel_id, user_id),
    FOREIGN KEY (channel_id, kind) REFERENCES channels (id, kind) ON DELETE CASCADE
);
CREATE INDEX dm_recipients_user_idx ON dm_recipients (user_id, channel_id);

-- Guarantees a single 1:1 DM per pair of users, even under concurrent opens.
CREATE TABLE dm_pairs (
    user_low   BIGINT   NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    user_high  BIGINT   NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    channel_id BIGINT   NOT NULL UNIQUE,
    kind       SMALLINT NOT NULL DEFAULT 3 CHECK (kind = 3),
    PRIMARY KEY (user_low, user_high),
    CHECK (user_low < user_high),
    FOREIGN KEY (channel_id, kind) REFERENCES channels (id, kind) ON DELETE CASCADE
);
CREATE INDEX dm_pairs_high_idx ON dm_pairs (user_high);

-- Per-channel allow/deny, targeting exactly one role or one member.
CREATE TABLE channel_overwrites (
    server_id  BIGINT NOT NULL,
    channel_id BIGINT NOT NULL,
    role_id    BIGINT,
    user_id    BIGINT,
    allow      BIGINT NOT NULL DEFAULT 0 CHECK (allow >= 0),
    deny       BIGINT NOT NULL DEFAULT 0 CHECK (deny  >= 0),
    FOREIGN KEY (server_id, channel_id)
        REFERENCES channels (server_id, id) ON DELETE CASCADE,
    FOREIGN KEY (server_id, role_id)
        REFERENCES roles (server_id, id) ON DELETE CASCADE,
    FOREIGN KEY (server_id, user_id)
        REFERENCES server_members (server_id, user_id) ON DELETE CASCADE,
    CHECK (num_nonnulls(role_id, user_id) = 1),
    CHECK (allow & deny = 0),
    UNIQUE NULLS NOT DISTINCT (channel_id, role_id, user_id)
);
CREATE INDEX channel_overwrites_role_idx ON channel_overwrites (server_id, role_id) WHERE role_id IS NOT NULL;
CREATE INDEX channel_overwrites_user_idx ON channel_overwrites (server_id, user_id) WHERE user_id IS NOT NULL;

-- ── Messages ────────────────────────────────────────────────────────
-- PK (channel_id, id) serves keyset pagination directly:
--   WHERE channel_id = $1 AND id < $2 ORDER BY id DESC LIMIT 50
-- and leaves room for hash partitioning by channel_id later.
CREATE TABLE messages (
    id          BIGINT NOT NULL CHECK (id > 0),
    channel_id  BIGINT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    author_id   BIGINT REFERENCES users (id) ON DELETE SET NULL, -- NULL = deleted user
    reply_to_id BIGINT,
    content     TEXT NOT NULL CHECK (char_length(content) <= 4000),
    attachment_count SMALLINT NOT NULL DEFAULT 0 CHECK (attachment_count BETWEEN 0 AND 10),
    nonce       TEXT CHECK (char_length(nonce) BETWEEN 1 AND 64), -- client retry dedupe
    pinned      BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    edited_at   TIMESTAMPTZ,
    deleted_at  TIMESTAMPTZ,
    PRIMARY KEY (channel_id, id),
    FOREIGN KEY (channel_id, reply_to_id)
        REFERENCES messages (channel_id, id) ON DELETE SET NULL (reply_to_id),
    -- Soft-deleted rows keep their place in a thread but must be scrubbed.
    CHECK ((deleted_at IS NULL AND (content <> '' OR attachment_count > 0))
        OR (deleted_at IS NOT NULL AND content = ''))
);
CREATE UNIQUE INDEX messages_nonce_key  ON messages (channel_id, author_id, nonce) WHERE nonce IS NOT NULL;
CREATE INDEX messages_author_idx        ON messages (author_id);
CREATE INDEX messages_reply_idx         ON messages (channel_id, reply_to_id) WHERE reply_to_id IS NOT NULL;
CREATE INDEX messages_pinned_idx        ON messages (channel_id, id DESC) WHERE pinned;

-- ── Reactions ───────────────────────────────────────────────────────
-- The PK covers both "all reactions on these messages" and per-emoji counts.
CREATE TABLE message_reactions (
    channel_id BIGINT NOT NULL,
    message_id BIGINT NOT NULL,
    emoji      TEXT   NOT NULL CHECK (octet_length(emoji) BETWEEN 1 AND 64), -- Unicode sequence
    user_id    BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, message_id, emoji, user_id),
    FOREIGN KEY (channel_id, message_id)
        REFERENCES messages (channel_id, id) ON DELETE CASCADE
);
CREATE INDEX message_reactions_user_idx ON message_reactions (user_id);

-- ── Attachments ─────────────────────────────────────────────────────
-- Bytes live in object storage. Uploaded first (message_id NULL), then bound.
CREATE TABLE attachments (
    id           BIGINT PRIMARY KEY CHECK (id > 0),
    channel_id   BIGINT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    message_id   BIGINT,
    uploader_id  BIGINT REFERENCES users (id) ON DELETE SET NULL,
    object_key   TEXT   NOT NULL UNIQUE,
    filename     TEXT   NOT NULL CHECK (char_length(filename) BETWEEN 1 AND 255),
    content_type TEXT   NOT NULL CHECK (char_length(content_type) <= 127),
    size_bytes   BIGINT NOT NULL CHECK (size_bytes BETWEEN 1 AND 524288000),
    sha256       BYTEA  NOT NULL CHECK (octet_length(sha256) = 32),
    width        INTEGER CHECK (width  > 0),
    height       INTEGER CHECK (height > 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (channel_id, message_id)
        REFERENCES messages (channel_id, id) ON DELETE CASCADE
);
CREATE INDEX attachments_message_idx ON attachments (channel_id, message_id);
CREATE INDEX attachments_uploader_idx ON attachments (uploader_id);
CREATE INDEX attachments_orphan_idx  ON attachments (created_at) WHERE message_id IS NULL;

-- Outbox so cascaded deletes never leak files: a worker drains this table.
CREATE TABLE storage_deletions (
    object_key TEXT PRIMARY KEY,
    queued_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE FUNCTION queue_storage_deletion() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO storage_deletions (object_key) VALUES (OLD.object_key)
    ON CONFLICT DO NOTHING;
    RETURN OLD;
END;
$$;
CREATE TRIGGER attachments_queue_deletion AFTER DELETE ON attachments
    FOR EACH ROW EXECUTE FUNCTION queue_storage_deletion();

-- Unread markers. No FK to messages: the marker may outlive the message.
CREATE TABLE read_states (
    user_id              BIGINT NOT NULL REFERENCES users (id)    ON DELETE CASCADE,
    channel_id           BIGINT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    last_read_message_id BIGINT NOT NULL DEFAULT 0,
    mention_count        INTEGER NOT NULL DEFAULT 0 CHECK (mention_count >= 0),
    PRIMARY KEY (user_id, channel_id)
);
CREATE INDEX read_states_channel_idx ON read_states (channel_id);

CREATE TRIGGER user_settings_updated_at BEFORE UPDATE ON user_settings FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER users_updated_at    BEFORE UPDATE ON users    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER servers_updated_at  BEFORE UPDATE ON servers  FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER roles_updated_at    BEFORE UPDATE ON roles    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER channels_updated_at BEFORE UPDATE ON channels FOR EACH ROW EXECUTE FUNCTION set_updated_at();
