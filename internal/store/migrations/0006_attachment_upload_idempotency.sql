-- 附件上传幂等（attachment-send-contract v0 §5.1/Q1，schema v9）：可选 X-Upload-Id 按账号唯一映射到 files 行。
-- upload_id 仅由 POST /attachments 写入；无 header 的旧客户端保持旧行为（两列为 NULL）。
ALTER TABLE files ADD COLUMN upload_id TEXT CHECK (upload_id IS NULL OR (length(upload_id) BETWEEN 1 AND 64));
ALTER TABLE files ADD COLUMN upload_fingerprint TEXT CHECK (upload_fingerprint IS NULL OR length(upload_fingerprint) = 64);
CREATE UNIQUE INDEX ux_files_owner_upload_id ON files(owner_account_id, upload_id) WHERE upload_id IS NOT NULL;

INSERT OR IGNORE INTO schema_migrations (version, name, applied_at) VALUES (9, 'attachment-upload-idempotency', 0);
PRAGMA user_version = 9;
