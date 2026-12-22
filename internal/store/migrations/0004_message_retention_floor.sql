-- 服务端消息保留清理（schema v7）：conversations.messages_floor_seq 是已永久清理的最旧前缀上界。
-- 0 = 未清理；F>0 表示 seq <= F 的消息已不存在（仅最旧连续前缀，seq/last_seq 均不改）。
-- 消息页对外的 retainedFromSeq = messages_floor_seq + 1，指出服务端仍可提供的最小 seq。
ALTER TABLE conversations ADD COLUMN messages_floor_seq INTEGER NOT NULL DEFAULT 0 CHECK (messages_floor_seq >= 0);
INSERT OR IGNORE INTO schema_migrations (version, name, applied_at) VALUES (7, 'message-retention-floor', 0);
PRAGMA user_version = 7;
