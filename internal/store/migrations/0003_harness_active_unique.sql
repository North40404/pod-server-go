-- SERVER-07 修复（schema v6）：同一 (account_id, device_id) 只允许一条未吊销 harness。
-- 兼容 v5 已有数据：若历史并发 bug 已留下重复 active 行，保留 created_at,id 最早的一条，
-- 其余置 revoked_at（不硬删，避免级联删历史 agent_attachments；修复后的设备可用保留行）。
UPDATE harnesses
SET revoked_at = CAST(strftime('%s', 'now') AS INTEGER) * 1000
WHERE revoked_at IS NULL
  AND EXISTS (
    SELECT 1 FROM harnesses h2
    WHERE h2.account_id = harnesses.account_id AND h2.device_id = harnesses.device_id
      AND h2.revoked_at IS NULL
      AND (h2.created_at < harnesses.created_at OR (h2.created_at = harnesses.created_at AND h2.id < harnesses.id))
  );

CREATE UNIQUE INDEX ux_harnesses_device_active
  ON harnesses(account_id, device_id)
  WHERE revoked_at IS NULL;

INSERT OR IGNORE INTO schema_migrations (version, name, applied_at) VALUES (6, 'harness-active-unique', 0);
PRAGMA user_version = 6;
