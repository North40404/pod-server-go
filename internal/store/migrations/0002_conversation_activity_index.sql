-- SERVER-04 性能索引（schema v5）：ListConversations / ListConversationsForSync 的
-- ORDER BY updatedAt DESC, id ASC。updatedAt = max(created_at, last_message_at)，
-- 与 internal/store/conversations.go 的 updatedExpr 完全一致。
-- 只加表达式索引，不改表/字段/业务语义。
CREATE INDEX idx_conversations_updated
  ON conversations (
    CASE WHEN last_message_at IS NULL OR last_message_at < created_at THEN created_at ELSE last_message_at END DESC,
    id ASC
  );
INSERT OR IGNORE INTO schema_migrations (version, name, applied_at) VALUES (5, 'conversation-activity-index', 0);
PRAGMA user_version = 5;
