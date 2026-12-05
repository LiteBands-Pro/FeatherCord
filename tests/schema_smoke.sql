-- Run against a throwaway database that has the migration applied:
--   psql -v ON_ERROR_STOP=1 -d relay_test -f tests/schema_smoke.sql
\set ON_ERROR_STOP on
BEGIN;
INSERT INTO users(id,username,email,password_hash) VALUES (1,'alice','a@x.io','$argon2id$x'),(2,'bob','b@x.io','$argon2id$x');
INSERT INTO servers(id,owner_id,name) VALUES (10,1,'one'),(20,2,'two');
INSERT INTO server_members(server_id,user_id) VALUES (10,1),(10,2),(20,2);
INSERT INTO roles(id,server_id,name) VALUES (10,10,'@everyone'),(11,10,'mod'),(20,20,'@everyone'),(21,20,'x');
INSERT INTO member_roles VALUES (10,2,11);
INSERT INTO channels(id,server_id,kind,name) VALUES (100,10,2,'cat'),(200,20,0,'other');
INSERT INTO channels(id,server_id,parent_id,kind,name) VALUES (101,10,100,0,'general');
INSERT INTO channels(id,kind) VALUES (300,3);
INSERT INTO dm_recipients(channel_id,kind,user_id) VALUES (300,3,1),(300,3,2);
INSERT INTO dm_pairs(user_low,user_high,channel_id) VALUES (1,2,300);
INSERT INTO channel_overwrites(server_id,channel_id,role_id,allow) VALUES (10,101,11,1);
INSERT INTO messages(id,channel_id,author_id,content,nonce) VALUES (1000,101,2,'hi','n1');
INSERT INTO messages(id,channel_id,author_id,reply_to_id,content) VALUES (1001,101,1,1000,'yo');
INSERT INTO messages(id,channel_id,author_id,content,attachment_count) VALUES (1002,300,1,'',1);
INSERT INTO message_reactions(channel_id,message_id,emoji,user_id) VALUES (101,1000,'👍',1);
INSERT INTO attachments(id,channel_id,message_id,uploader_id,object_key,filename,content_type,size_bytes,sha256)
VALUES (5000,300,1002,1,'k/1','a.png','image/png',10,decode(repeat('00',32),'hex'));
COMMIT;

CREATE FUNCTION pg_temp.must_fail(q text) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
  BEGIN
    EXECUTE q;
    SET CONSTRAINTS ALL IMMEDIATE;
  EXCEPTION WHEN integrity_constraint_violation OR check_violation OR unique_violation OR foreign_key_violation THEN
    RETURN 'rejected';
  END;
  RAISE EXCEPTION 'accepted but should fail: %', q;
END $f$;

SELECT 'cross-server role', pg_temp.must_fail('INSERT INTO member_roles VALUES (10,2,21)');
SELECT 'assign @everyone', pg_temp.must_fail('INSERT INTO member_roles VALUES (10,2,10)');
SELECT 'cross-server category', pg_temp.must_fail('UPDATE channels SET parent_id=100 WHERE id=200');
SELECT 'owner not member', pg_temp.must_fail('INSERT INTO servers(id,owner_id,name) VALUES (30,1,''bad'')');
SELECT 'owner leaves', pg_temp.must_fail('DELETE FROM server_members WHERE server_id=10 AND user_id=1');
SELECT 'email case dup', pg_temp.must_fail('INSERT INTO users(id,username,email,password_hash) VALUES (3,''carl'',''A@X.io'',''$argon2id$x'')');
SELECT 'nonce dup', pg_temp.must_fail('INSERT INTO messages(id,channel_id,author_id,content,nonce) VALUES (1003,101,2,''hi'',''n1'')');
SELECT 'cross-channel reply', pg_temp.must_fail('INSERT INTO messages(id,channel_id,author_id,reply_to_id,content) VALUES (1004,200,2,1000,''x'')');
SELECT 'empty message', pg_temp.must_fail('INSERT INTO messages(id,channel_id,author_id,content) VALUES (1005,101,2,'''')');
SELECT 'dm with server', pg_temp.must_fail('INSERT INTO channels(id,server_id,kind,name) VALUES (301,10,3,''x'')');
SELECT 'recipient on guild channel', pg_temp.must_fail('INSERT INTO dm_recipients(channel_id,kind,user_id) VALUES (101,3,1)');
SELECT 'second DM for pair', pg_temp.must_fail('INSERT INTO dm_pairs(user_low,user_high,channel_id) VALUES (1,2,300)');
SELECT 'reaction dup', pg_temp.must_fail('INSERT INTO message_reactions(channel_id,message_id,emoji,user_id) VALUES (101,1000,''👍'',1)');
SELECT 'dup overwrite', pg_temp.must_fail('INSERT INTO channel_overwrites(server_id,channel_id,role_id) VALUES (10,101,11)');

DELETE FROM messages WHERE id=1000;
DO $$ BEGIN
  ASSERT (SELECT reply_to_id IS NULL AND channel_id=101 FROM messages WHERE id=1001), 'reply not nulled';
  ASSERT NOT EXISTS (SELECT 1 FROM message_reactions), 'reactions not cascaded';
END $$;
DELETE FROM channels WHERE id IN (100,300);
DO $$ BEGIN
  ASSERT (SELECT parent_id IS NULL AND server_id=10 FROM channels WHERE id=101), 'category not nulled';
  ASSERT EXISTS (SELECT 1 FROM storage_deletions WHERE object_key='k/1'), 'file not queued';
  ASSERT NOT EXISTS (SELECT 1 FROM dm_pairs), 'dm pair not cascaded';
END $$;
DELETE FROM servers WHERE id=10;
DELETE FROM users WHERE id=1;
DO $$ BEGIN
  ASSERT NOT EXISTS (SELECT 1 FROM channels WHERE server_id=10), 'channels not cascaded';
  ASSERT NOT EXISTS (SELECT 1 FROM messages), 'messages not cascaded';
END $$;
SELECT 'ALL SCHEMA CHECKS PASSED';
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM messages WHERE channel_id=101 AND id<9999 ORDER BY id DESC LIMIT 50;
