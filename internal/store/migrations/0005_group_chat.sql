-- 群聊一期（schema v8）：group_settings 增加 agent 邀请开关；沿用 member_invite 的布尔语义
--（0=owner_only，1=all_members），max_members 改为 account+agent 合计人数上限（默认 50），
-- max_agents / join_policy / visibility 不再作为一期可配置项读取（旧列保留以兼容历史数据）。
ALTER TABLE group_settings ADD COLUMN agent_invite_enabled INTEGER NOT NULL DEFAULT 1 CHECK (agent_invite_enabled IN (0,1));

-- 一期 maxMembers 固定默认 50；已有历史群设置归一到该值，join_policy 固定 invite_only。
UPDATE group_settings SET max_members = 50, join_policy = 'invite_only';

-- 旧 group conversation 若没有 group_settings 行，补默认值（agent_invite_enabled 默认 1）。
INSERT OR IGNORE INTO group_settings (conversation_id, updated_at)
SELECT id, created_at FROM conversations WHERE type = 'group' AND deleted_at IS NULL;

INSERT OR IGNORE INTO schema_migrations (version, name, applied_at) VALUES (8, 'group-chat-v1', 0);
PRAGMA user_version = 8;
