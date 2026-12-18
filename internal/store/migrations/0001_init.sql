-- ============================================================================
-- 0001_init.sql — pod-server-go 数据库初始化迁移（schema v4；目标 PRAGMA user_version = 4）
--
-- 来源：docs/pod-app/rust-rewrite/server/schema.sql（S2《SQLite Schema、迁移与核心事务》配套的
--       全量 DDL，**唯一 DDL 权威**；账号系统按 protocol/账号系统规范-v0.3.md 收口）。本文件为来源
--       文件的派生：表 / 列 / 约束 / 索引 / 注释 / 种子数据与来源一致。如需改 schema，先改 docs 的
--       来源文件再同步本文件（P1-开工计划 §1、S2 §8）。
--
-- 版本：文件序号 0001，落库后 schema 版本 = 4（PRAGMA user_version = 4）。v4 是登录系统 v0.4 新基线：
--       accounts 以 recovery_pubkey 替代 recoveryCode 摘要；devices 增 fingerprint + device_roles；
--       新增 device_requests；删除 pairing_codes。v1/v2/v3 库不迁移、不兼容，请停服后删除 dataDir
--       （含 -wal/-shm）与旧备份，以本文件重建后重新注册。
-- 执行：由 internal/store 的迁移器在单个 BEGIN IMMEDIATE 事务内**逐条**执行；脚本自身不含
--       BEGIN/COMMIT（与来源约定一致，见来源文件头部「用法」）。执行成功后 user_version = 3，并写入
--       schema_migrations(4, 'schema-v4')、id_sequences 9 行、revs('global') 初值。
-- 幂等：本脚本只用于**空库初始化**；迁移器先读 PRAGMA user_version 再决定是否执行，不会重复执行
--       （表已存在时重复执行会报错，符合来源文件「不重复执行」的约定）。
-- ============================================================================


-- ============================================================================
-- pod-server-go SQLite Schema（v4，PRAGMA user_version = 4）
-- 配套文档：docs/pod-app/rust-rewrite/server/02-sqlite-schema.md、
--           docs/pod-app/rust-rewrite/protocol/账号系统规范-v0.3.md
-- 适用：空库初始化（**新基线，不做数据库迁移**：旧库/旧备份一律作废，清库重建后重新注册）
-- 用法：sqlite3 <dataDir>/pod-server.sqlite < schema.sql
--       （脚本不含 BEGIN/COMMIT，由初始化器/迁移器包在单个事务里执行）
--
-- v4 变更（登录与设备信任 v0.4）：
--   * accounts：删除 recovery_hash/recovery_created_at，新增 recovery_pubkey（base64url 43 字符）；
--     活动账号必须有恢复公钥；注销 tombstone 清空恢复公钥；
--   * devices：新增 fingerprint（SHA-256(raw32)[0:8] 小写 16 hex）；
--   * device_roles：设备=身份、角色=授权；同设备可同时持 app/harness 角色；
--   * device_requests：新设备/桥接 pending、批准、requestToken 哈希、roles_json、状态机；
--   * pairing_codes：删除（新设备唯一主路径=pending+老设备批准）；
--   * id_sequences：新增 device_request（dr{n}）。
--
-- 历史变更（v2，保留供追溯；v2 库已不兼容，需清库重建）：
--   B8  agent_grants：增 scope=conversation|friends、conversation_id 可空（改为内部行号主键 +
--       两条部分唯一索引，保证 scope=conversation 时 (agent,conversation) 唯一、friends 时每 agent 一条）
--   B8  group_settings：增 join_policy、rules_version；visibility 仅 private；member_invite 默认 0；
--       max_members CHECK 1–500；max_agents CHECK 0–50
--   B8  harnesses 增 version（仅展示）；agents.name 改 1–32；messages 增 reply_to_message_id/reply_to_seq；
--       id_sequences 增 message（m{n}）与 invite（i{n}，R2/P3 启用）
--   B7  未读定义改精确 count（messages/cursors 注释同步；废弃 last_seq - readSeq）
--   B9  idempotency_keys：主键改 principal 维度 (principal_kind, principal_id, client_msg_id)，
--       增 body_hash，保留 account_id/conversation_id
--   B11 attach 语义注释改为 409 agent_already_attached（无自动 detach；保留 owner force detach 路径）
--   B12 新增引用表 message_attachments（S4 下载授权 / S5 文件域依赖）
--   其他 新增 harness_acks（草案 §8.5）；files/drive_files 增配额 SUM(size) 覆盖索引；
--        **不引入 quota_usage 表**（配额用 SUM(size)+覆盖索引，见文档 §5.7）
--
-- 约定：
--   * 时间一律 UTC 毫秒整数（INTEGER）；布尔用 INTEGER 0/1
--   * 外键需连接级 PRAGMA foreign_keys=ON；本脚本不改变任何连接级 PRAGMA
--   * 所有标识符 snake_case；对外 DTO camelCase 由 api 层映射（protocol/00-约定.md）
--   * v4 冻结值直接写死：messageId=m{n}、消息附件 ≤10、mentions ≤32、附件/网盘配额 1 GiB、
--     pending 附件 TTL 60 min、历史消息默认全量保留；不再有「占位/待冻结」字段
--   * 表名/列名/索引名尽量对齐旧实现（audit/02-social / 05-server-api / 06-server-storage）
-- ============================================================================


-- ============================================================================
-- 0. 元数据与号段（不承载业务实体）
-- ============================================================================

-- ID 号段分配器：ID 由服务端统一发号、号段不回收（草案 §1.1/§2.1）。
--   device → d1；agent → a1；harness → h1；conversation → c1（dm）；
--   group → g20000001（group 类型会话，沿用旧群号段习惯）；friend_request → fr1；
--   message → m1（messageId=m{n} 已冻结）；invite → i1（R2 群邀请，P3 启用）。
--   accountId 不在本表发号：注册时由服务端 CSPRNG 生成 13 字符 Crockford base32（账号系统 v0.3 §2）。
--   token 使用 tokens 内部 INTEGER 主键，不占号段。
CREATE TABLE id_sequences (
  name       TEXT PRIMARY KEY,
  next_value INTEGER NOT NULL CHECK (next_value >= 1),
  updated_at INTEGER NOT NULL
) WITHOUT ROWID;

-- 迁移审计日志。权威版本号是 PRAGMA user_version；本表只记录「谁在何时执行了哪步」，便于排查。
CREATE TABLE schema_migrations (
  version    INTEGER PRIMARY KEY,
  name       TEXT NOT NULL,
  applied_at INTEGER NOT NULL
) WITHOUT ROWID;

-- 结构版本计数（草案 §6，已冻结）：全局单调 rev，同账号全部设备共享同一 rev；
-- 只统计结构变更（会话/成员/资料/好友/agent 可见性与 attach/设备/账号资料），
-- 新消息、已读游标、typing、补拉分页不 bump。name 恒为 'global'（保留列以便未来分区）。
CREATE TABLE revs (
  name       TEXT PRIMARY KEY,
  value      INTEGER NOT NULL DEFAULT 0 CHECK (value >= 0),
  updated_at INTEGER NOT NULL
) WITHOUT ROWID;


-- ============================================================================
-- 1. 账号 / 设备 / 凭证（对齐 protocol/01-auth-identity.md）
-- ============================================================================

-- 账号。账号系统 v0.3：唯一标识是随机 13 字符 accountId（65-bit，Crockford base32 小写、无前缀），
-- 没有 username；默认昵称 `Pod 用户` 由服务端写入（昵称可重复、无唯一约束）。
-- 注销采用 tombstone（保留 id/deleted_at，清空个人信息），见 01 §9.2。
CREATE TABLE accounts (
  id                 TEXT PRIMARY KEY,             -- 13 字符 Crockford base32 小写；随机、不可变、不复用
  nickname           TEXT NOT NULL DEFAULT '',     -- 可变显示名；活动账号 1–32，注销后清空
  avatar             TEXT NOT NULL DEFAULT '',     -- v3 兼容：base64/URL 由 06 冻结
  password_hash      TEXT,                          -- Argon2id PHC 字符串；注销后 NULL
  recovery_pubkey    TEXT,                          -- base64url(no padding) 32B Ed25519 恢复公钥；种子只在客户端
  recovery_email     TEXT,                          -- R2 预留（邮件找回，01 §4.7）；仅存储不校验
  created_at         INTEGER NOT NULL,
  banned_at          INTEGER,                       -- 封禁：删 token + 断 SSE，设备行保留（01 §9.1）
  deleted_at         INTEGER,                       -- 注销 tombstone（01 §9.2）
  CHECK (length(id) = 13
         AND id NOT GLOB '*[^0-9abcdefghjkmnpqrstvwxyz]*'),  -- 账号系统 v0.3 §2.1 冻结格式
  CHECK (length(nickname) <= 32),
  CHECK (length(avatar) <= 65535),
  CHECK (recovery_pubkey IS NULL
         OR (length(recovery_pubkey) = 43
             AND recovery_pubkey NOT GLOB '*[^A-Za-z0-9_-]*')),
  -- 活动账号必须有昵称；注销后个人信息必须清空
  CHECK (deleted_at IS NOT NULL OR length(nickname) BETWEEN 1 AND 32),
  CHECK (deleted_at IS NOT NULL OR recovery_pubkey IS NOT NULL),
  CHECK (deleted_at IS NULL OR (password_hash IS NULL AND nickname = '' AND avatar = ''
                                AND recovery_pubkey IS NULL))
);
-- 恢复种子找回：恢复公钥全局唯一；注销行清空恢复公钥，不参与索引。
CREATE UNIQUE INDEX ux_accounts_recovery_pubkey
  ON accounts(recovery_pubkey) WHERE recovery_pubkey IS NOT NULL;

-- 设备：每台设备一对 ed25519 密钥；公钥在同一账号内唯一（跨账号允许同公钥，01 §3.3）。
-- 已吊销设备行保留用于审计与登录提示；活动设备数上限（默认 10）由应用在事务内计数。
CREATE TABLE devices (
  id           TEXT PRIMARY KEY,                    -- d{n}
  account_id   TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  pubkey       TEXT NOT NULL,                       -- base64url(no padding) 32B Ed25519，43 字符
  fingerprint  TEXT NOT NULL,                       -- SHA-256(raw 32B pubkey) 前 8 字节，小写 16 hex
  name         TEXT NOT NULL,                       -- 1–32 字符，服务端 trim + 去控制字符
  platform     TEXT,                                -- windows|android|linux|macos|other，仅展示
  created_at   INTEGER NOT NULL,
  last_seen_at INTEGER,                             -- 鉴权请求节流更新（≥60s 一次，01 §5.2）
  revoked_at   INTEGER,
  UNIQUE (account_id, pubkey),
  UNIQUE (account_id, id),                          -- 供 tokens/cursors/harnesses 复合外键引用
  CHECK (length(pubkey) = 43 AND pubkey NOT GLOB '*[^A-Za-z0-9_-]*'),
  CHECK (length(fingerprint) = 16 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
  CHECK (length(name) BETWEEN 1 AND 32),
  CHECK (platform IS NULL OR platform IN ('windows','android','linux','macos','other'))
);
CREATE INDEX idx_devices_account ON devices(account_id, created_at);
CREATE INDEX idx_devices_active  ON devices(account_id) WHERE revoked_at IS NULL;

-- token：只存 sha256(token) 摘要，明文只在响应中出现一次（01 §7.1；43 字符 base64url）。
-- 同设备同 role 至多一个活动 token；同 role 再登录 = 隐式轮换（旧行置 superseded_at）；
-- 同设备允许同时持 1 个 app + 1 个 harness token（01 §7.1、草案 §2.4）。
CREATE TABLE tokens (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,  -- 内部流水号，不对外（01 §1.2）
  account_id    TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  device_id     TEXT NOT NULL,
  role          TEXT NOT NULL CHECK (role IN ('app','harness')),
  digest        TEXT NOT NULL,                      -- sha256(token) 小写 hex（64 字符）
  created_at    INTEGER NOT NULL,
  superseded_at INTEGER,                            -- 被同 device+role 新登录替换
  revoked_at    INTEGER,                            -- 设备吊销/封禁/注销时显式置位
  expires_at    INTEGER,                            -- v4.0 = NULL（token.ttl 默认关闭，01 §7.1）
  UNIQUE (digest),
  FOREIGN KEY (account_id, device_id) REFERENCES devices(account_id, id) ON DELETE CASCADE,
  CHECK (length(digest) = 64 AND digest NOT GLOB '*[^0-9a-f]*')
);
CREATE UNIQUE INDEX ux_tokens_active ON tokens(device_id, role)
  WHERE superseded_at IS NULL AND revoked_at IS NULL;
CREATE INDEX idx_tokens_account ON tokens(account_id);
CREATE INDEX idx_tokens_device  ON tokens(device_id);

-- 设备角色：设备=身份，角色=授权。一台设备可同时拥有 app + harness 角色并持两种 token；
-- 角色只在入网 pending 时授予（v0.4 §6.4/§9.2）。
CREATE TABLE device_roles (
  device_id  TEXT NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
  role       TEXT NOT NULL CHECK (role IN ('app','harness')),
  created_at INTEGER NOT NULL,
  PRIMARY KEY (device_id, role)
) WITHOUT ROWID;
CREATE INDEX idx_device_roles_role ON device_roles(role);

-- 新设备/桥接入网 pending（v0.4 §6）：request_id=dr{n}，device_id 预分配；
-- request_token 明文只返回给创建者，服务端只存 sha256 hex；roles_json 仅存储原始 roles，
-- canonical 重建时按字典序生成 roles 串（见 auth/canonical.go）。
CREATE TABLE device_requests (
  id                 TEXT PRIMARY KEY,              -- dr{n}
  account_id         TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  device_id          TEXT NOT NULL,                 -- 预分配 d{n}；批准后使用的设备 ID
  pubkey             TEXT NOT NULL,                 -- 新设备 Ed25519 公钥（base64url 43）
  fingerprint        TEXT NOT NULL,                 -- 16 小写 hex
  roles_json         TEXT NOT NULL,                 -- ["app"] / ["harness"] / ["app","harness"]
  name               TEXT NOT NULL,
  platform           TEXT,
  state              TEXT NOT NULL CHECK (state IN ('pending','approved','rejected','expired','invalidated')),
  request_token_hash TEXT NOT NULL,                 -- sha256(requestToken) 小写 hex
  created_at         INTEGER NOT NULL,
  expires_at         INTEGER NOT NULL,
  resolved_at        INTEGER,
  approved_by        TEXT REFERENCES devices(id) ON DELETE SET NULL,
  CHECK (length(pubkey) = 43 AND pubkey NOT GLOB '*[^A-Za-z0-9_-]*'),
  CHECK (length(fingerprint) = 16 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
  CHECK (length(roles_json) BETWEEN 7 AND 24),
  CHECK (length(request_token_hash) = 64 AND request_token_hash NOT GLOB '*[^0-9a-f]*'),
  CHECK (length(name) BETWEEN 1 AND 32),
  CHECK (platform IS NULL OR platform IN ('windows','android','linux','macos','other'))
);
CREATE UNIQUE INDEX ux_dr_token ON device_requests(request_token_hash);
CREATE UNIQUE INDEX ux_dr_pending ON device_requests(account_id, pubkey) WHERE state='pending';
CREATE INDEX idx_dr_account_state ON device_requests(account_id, state);
CREATE INDEX idx_dr_expires ON device_requests(expires_at) WHERE state='pending';

-- 说明：登录挑战 nonce 依据 01 §6.3 保存在单进程内存（120s TTL、一次性、同 (accountId,deviceId)
-- 最多 3 个未用），不建表、不落库；重启即失效由客户端重走挑战兜底。若将来支持多实例再评估持久化。


-- ============================================================================
-- 2. Agent / Harness / attach（对齐 protocol/00-约定.md §2/§5、草案 §8）
-- ============================================================================

-- agent 属于账号，稳定 ID、不绑定 harness、软删不复用；可见性 private|friends|group
-- （D10 无 public）；name 1–32（草案 §8.3）。
CREATE TABLE agents (
  id               TEXT PRIMARY KEY,                 -- a{n}
  owner_account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  name             TEXT NOT NULL,
  avatar           TEXT NOT NULL DEFAULT '',
  visibility       TEXT NOT NULL DEFAULT 'private'
                   CHECK (visibility IN ('private','friends','group')),
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL,
  deleted_at       INTEGER,
  CHECK (length(name) BETWEEN 1 AND 32)
);
CREATE INDEX idx_agents_owner ON agents(owner_account_id, deleted_at);

-- harness：桥接进程实例（DSH 或其它框架），身份 = 一台设备的 role=harness token（01 §8）。
-- version 为自由串、仅展示，不作为协议版本判定（草案 §8.2）；capabilities 只校验类型/范围与保存。
CREATE TABLE harnesses (
  id                TEXT PRIMARY KEY,                -- h{n}
  account_id        TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  device_id         TEXT NOT NULL,                   -- harness 归属设备（01 §8.3）
  type              TEXT NOT NULL CHECK (type IN ('dsh','other')),
  name              TEXT NOT NULL,
  version           TEXT NOT NULL DEFAULT '',        -- 自由串仅展示（草案 §8.2）
  capabilities_json TEXT NOT NULL DEFAULT '{}',      -- 能力快照（markdown/语音/图片/并发等）JSON ≤4 KiB，服务端不解释
  created_at        INTEGER NOT NULL,
  last_seen_at      INTEGER,
  revoked_at        INTEGER,
  FOREIGN KEY (account_id, device_id) REFERENCES devices(account_id, id) ON DELETE CASCADE,
  CHECK (length(name) BETWEEN 1 AND 64),
  CHECK (length(version) <= 64)
);
CREATE INDEX idx_harnesses_account ON harnesses(account_id, device_id);

-- agent 与 harness 的承载关系（草案 §8.4）。同一 agent 同一时间至多一条 attached（R1 一 agent 一 harness）；
-- 另一 harness attach 已 attached 的 agent → 409 agent_already_attached（body 带 currentHarnessId），
-- **不做自动 detach/迁移**；切换承载 = owner 先 force detach 再 attach。历史 detached 行保留审计。
-- attachment.slot（R2 多实例预留）R1 恒 null，故不建列。
CREATE TABLE agent_attachments (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  agent_id    TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
  harness_id  TEXT NOT NULL REFERENCES harnesses(id) ON DELETE CASCADE,
  status      TEXT NOT NULL CHECK (status IN ('attached','detached')),
  attached_at INTEGER NOT NULL,
  detached_at INTEGER,
  CHECK ((status = 'detached') = (detached_at IS NOT NULL))
);
CREATE UNIQUE INDEX ux_agent_attachments_active ON agent_attachments(agent_id)
  WHERE status = 'attached';
CREATE INDEX idx_agent_attachments_harness ON agent_attachments(harness_id, status);
CREATE INDEX idx_agent_attachments_history ON agent_attachments(agent_id, attached_at DESC);


-- ============================================================================
-- 3. 社交：好友申请 / 关系 / 隐私（对齐 protocol/02-social-friends.md §3.1，草案 §3.2）
-- ============================================================================

-- 好友申请（状态机主体，fr{n}）。终态行保留 90 天用于冷却与反滥用（02 §9）；
-- 规范化列 a<b 用于「同一对账号最多 1 条 pending」的唯一约束。
CREATE TABLE friend_requests (
  request_id      TEXT PRIMARY KEY,                  -- fr{n}
  a_account_id    TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  b_account_id    TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  from_account_id TEXT NOT NULL,                     -- 发起方 A
  to_account_id   TEXT NOT NULL,                     -- 被申请方 B
  state           TEXT NOT NULL DEFAULT 'pending'
                  CHECK (state IN ('pending','accepted','rejected','cancelled','expired')),
  message         TEXT,                              -- 申请留言，≤200 字（02 §5）
  created_at      INTEGER NOT NULL,
  responded_at    INTEGER,
  CHECK (a_account_id < b_account_id),               -- UTF-8 字典序（BINARY collation）
  CHECK (from_account_id IN (a_account_id, b_account_id)),
  CHECK (to_account_id   IN (a_account_id, b_account_id)),
  CHECK (from_account_id <> to_account_id),
  CHECK ((state = 'pending') = (responded_at IS NULL)),
  CHECK (message IS NULL OR length(message) <= 200)
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux_friend_requests_pending ON friend_requests(a_account_id, b_account_id)
  WHERE state = 'pending';
CREATE INDEX idx_friend_requests_inbox  ON friend_requests(to_account_id, created_at DESC)
  WHERE state = 'pending';
CREATE INDEX idx_friend_requests_outbox ON friend_requests(from_account_id, created_at DESC)
  WHERE state = 'pending';
CREATE INDEX idx_friend_requests_pair   ON friend_requests(a_account_id, b_account_id, created_at DESC);
CREATE INDEX idx_friend_requests_ttl    ON friend_requests(created_at) WHERE state = 'pending';
CREATE INDEX idx_friend_requests_terminal ON friend_requests(created_at) WHERE state <> 'pending';

-- 好友/拉黑关系（accepted|blocked）。一对账号最多一行；删除好友=删行；拉黑=改状态。
CREATE TABLE friendships (
  a_account_id          TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  b_account_id          TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  status                TEXT NOT NULL CHECK (status IN ('accepted','blocked')),
  blocked_by_account_id TEXT,                        -- 拉黑发起方（status=blocked 时必填）
  created_at            INTEGER NOT NULL,            -- accepted 时 = 成为好友时间（since）
  updated_at            INTEGER NOT NULL,
  PRIMARY KEY (a_account_id, b_account_id),
  CHECK (a_account_id < b_account_id),
  CHECK (blocked_by_account_id IS NULL
         OR blocked_by_account_id IN (a_account_id, b_account_id)),
  CHECK ((status = 'blocked') = (blocked_by_account_id IS NOT NULL))
) WITHOUT ROWID;
CREATE INDEX idx_friendships_a ON friendships(a_account_id, status, created_at DESC);
CREATE INDEX idx_friendships_b ON friendships(b_account_id, status, created_at DESC);
CREATE INDEX idx_friendships_blocked ON friendships(blocked_by_account_id, updated_at DESC)
  WHERE status = 'blocked';

-- 社交隐私设置（每个账号一行；缺行时按默认值处理，见 02 §6.5）。
CREATE TABLE social_privacy (
  account_id            TEXT PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
  friend_request_policy TEXT NOT NULL DEFAULT 'exact_id'
                        CHECK (friend_request_policy IN ('exact_id','closed')),
  presence_visibility   TEXT NOT NULL DEFAULT 'nobody'
                        CHECK (presence_visibility IN ('nobody','friends')),
  updated_at            INTEGER NOT NULL
) WITHOUT ROWID;


-- ============================================================================
-- 4. 会话 / 成员 / 授权 / 群设置（对齐草案 §4.1、§7.1）
-- ============================================================================

-- 会话：dm_user | dm_agent | group；群就是 type=group 的会话（g{n}）。
-- 消息 seq 的唯一分配点：conversations.last_seq 在写事务内自增（见文档 §6.1）。
CREATE TABLE conversations (
  id              TEXT PRIMARY KEY,                  -- c{n}（dm）/ g{n}（group）
  type            TEXT NOT NULL CHECK (type IN ('dm_user','dm_agent','group')),
  dm_key          TEXT,                              -- 非群去重键：'acc0000000001:acc0000000002' / 'acc0000000001:a2'（dm_agent 为 (account,agentId) 唯一）
  title           TEXT NOT NULL DEFAULT '',          -- 群名（dm 为空）
  avatar          TEXT NOT NULL DEFAULT '',          -- 群头像
  created_by       TEXT REFERENCES accounts(id) ON DELETE SET NULL,
  created_at      INTEGER NOT NULL,
  last_seq        INTEGER NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
  last_message_at INTEGER,
  deleted_at      INTEGER,                           -- 群解散/会话归档（03/04 冻结语义）
  CHECK (type <> 'group' OR dm_key IS NULL),
  CHECK ((last_message_at IS NULL) = (last_seq = 0))
) WITHOUT ROWID;
-- dm_key 非空 = 当前活跃 DM 的去重键；解除好友后是否置 NULL（复用旧会话 vs 新建）
-- 仍属未决（草案 §13-5，归 03/lead），不影响本表结构。
CREATE UNIQUE INDEX ux_conversations_dm_key ON conversations(dm_key) WHERE dm_key IS NOT NULL;
CREATE INDEX idx_conversations_activity ON conversations(last_message_at DESC)
  WHERE last_message_at IS NOT NULL;

-- 会话成员：账号与 agent 多态成员；群角色 owner|admin|member，agent 固定 member。
-- left_at 非空 = 已退出（软退保留历史）；重新加入复用同一行。
CREATE TABLE conversation_members (
  conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
  member_kind     TEXT NOT NULL CHECK (member_kind IN ('account','agent')),
  member_id       TEXT NOT NULL,                     -- accountId 或 agentId（多态，不建跨表外键）
  role            TEXT NOT NULL DEFAULT 'member' CHECK (role IN ('owner','admin','member')),
  joined_at       INTEGER NOT NULL,
  invited_by      TEXT,                              -- 邀请人 accountId（可空）
  left_at         INTEGER,
  PRIMARY KEY (conversation_id, member_kind, member_id),
  CHECK (member_kind <> 'agent' OR role = 'member')
) WITHOUT ROWID;
CREATE INDEX idx_members_member ON conversation_members(member_kind, member_id, conversation_id)
  WHERE left_at IS NULL;
CREATE INDEX idx_members_active ON conversation_members(conversation_id, member_kind)
  WHERE left_at IS NULL;

-- agent 在会话/好友维度的 owner 授权（草案 §7.1，合并裁决 #6、B8）：
--   scope='conversation'：绑定一个 group 会话，conversation_id 必填；
--   scope='friends'：friends 可见性下跨 owner 私聊总开关，conversation_id 为 NULL，每 agent 至多一行。
-- 无行 = 默认 allow_mention=1、allow_dm=0；具体判定归 S4（allowMention/allowDm 过滤见草案 §7.5）。
-- 用内部行号主键 + 部分唯一索引，避免 conversation_id 可空与 WITHOUT ROWID 主键 NOT NULL 的冲突。
CREATE TABLE agent_grants (
  id              INTEGER PRIMARY KEY,               -- 内部行号，不对外
  agent_id        TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
  scope           TEXT NOT NULL CHECK (scope IN ('conversation','friends')),
  conversation_id TEXT REFERENCES conversations(id) ON DELETE CASCADE,
  allow_mention   INTEGER NOT NULL DEFAULT 1 CHECK (allow_mention IN (0,1)),
  allow_dm        INTEGER NOT NULL DEFAULT 0 CHECK (allow_dm IN (0,1)),
  granted_by      TEXT REFERENCES accounts(id) ON DELETE SET NULL,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  CHECK (scope <> 'conversation' OR conversation_id IS NOT NULL),
  CHECK (scope <> 'friends'      OR conversation_id IS NULL)
);
CREATE UNIQUE INDEX ux_agent_grants_conversation ON agent_grants(agent_id, conversation_id)
  WHERE scope = 'conversation';
CREATE UNIQUE INDEX ux_agent_grants_friends ON agent_grants(agent_id)
  WHERE scope = 'friends';
CREATE INDEX idx_agent_grants_conversation ON agent_grants(conversation_id);

-- 群设置（每群一行；dm 无）。字段口径已冻结（草案 §7.1）：
--   max_members 默认 50、1–500（含群主、不含 agent）；max_agents 默认 10、0–50；
--   member_invite 默认 0（false；owner/admin 恒可邀请）；join_policy 默认 invite_only（无 open）；
--   visibility 保留字段恒 private（群不可发现）；rules_json 服务端只校验形状并存储、执行归 harness；
--   rules_version 每次规则变更 +1（草案 A8，随 ConversationSync/settings 下发）。
CREATE TABLE group_settings (
  conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
  max_members     INTEGER NOT NULL DEFAULT 50  CHECK (max_members BETWEEN 1 AND 500),
  max_agents      INTEGER NOT NULL DEFAULT 10  CHECK (max_agents BETWEEN 0 AND 50),
  member_invite   INTEGER NOT NULL DEFAULT 0   CHECK (member_invite IN (0,1)),
  join_policy     TEXT NOT NULL DEFAULT 'invite_only'
                  CHECK (join_policy IN ('invite_only','request','closed')),
  visibility      TEXT NOT NULL DEFAULT 'private' CHECK (visibility = 'private'),
  rules_json      TEXT NOT NULL DEFAULT '{}',
  rules_version   INTEGER NOT NULL DEFAULT 0 CHECK (rules_version >= 0),
  updated_at      INTEGER NOT NULL
) WITHOUT ROWID;


-- ============================================================================
-- 5. 消息 / 幂等 / 游标 / harness 入站游标（对齐草案 §4）
-- ============================================================================

-- 消息：主键 (conversation_id, seq) 即「会话内严格递增」的落库形态；seq 不重编号、不重用。
-- v4 默认**全量保留**（草案 A5/§4.5），本表无 TTL 列；可选运维清理只按最旧连续前缀删除，
-- 不在保留区间产生中间空洞（见文档 §7.1）。
--   message_id = m{n}（草案冻结；全局唯一、不可变、不用于排序，排序唯一权威是 seq）
--   sender_name 为发送时快照（草案 A6，INV-9）；system 时 DTO name=null
--   attachments_json / mentions_json 是协议形状快照（A4：≤10；A3：≤32），不做 JSON1 查询（§2 P7）
--   reply_to_* 只存引用指针、不存引文快照；必须同会话且更早（reply_to_seq < seq），
--   message_id 与 seq 的一致性由 store 层在写入事务内校验（DB 不建自引用外键，见文档 §5.1）
CREATE TABLE messages (
  conversation_id  TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
  seq              INTEGER NOT NULL CHECK (seq >= 1),
  message_id       TEXT NOT NULL,                    -- m{n}，服务端生成、全局唯一、不可变
  sender_kind      TEXT NOT NULL CHECK (sender_kind IN ('account','agent','system')),
  sender_id        TEXT NOT NULL,                    -- accountId / agentId；system 存 ''（DTO id=null）
  sender_name      TEXT NOT NULL DEFAULT '',         -- 发送时昵称快照（草案 A6）
  text             TEXT NOT NULL DEFAULT '',
  at               INTEGER NOT NULL,
  attachments_json TEXT NOT NULL DEFAULT '[]',       -- MessageAttachment[] 快照（≤10）
  mentions_json    TEXT,                             -- MemberRef[] 快照（≤32；dm_user 恒 '[]'）
  reply_to_message_id TEXT,                          -- 被引用消息 messageId（可空）
  reply_to_seq     INTEGER,                          -- 被引用消息 seq（可空；必须 < 本消息 seq）
  PRIMARY KEY (conversation_id, seq),
  UNIQUE (message_id),
  CHECK (length(text) <= 4000),                      -- 正文 ≤4000 Unicode 码点（草案 §4.2）
  CHECK (length(text) > 0 OR attachments_json <> '[]'),
  CHECK ((reply_to_message_id IS NULL) = (reply_to_seq IS NULL)),
  CHECK (reply_to_seq IS NULL OR reply_to_seq >= 1),
  CHECK (reply_to_seq IS NULL OR reply_to_seq < seq),
  CHECK (message_id GLOB 'm[0-9]*'
         AND substr(message_id, 2) NOT GLOB '*[^0-9]*')   -- 冻结格式 m{数字}
) WITHOUT ROWID;
-- 消息按 conversation+seq 的范围扫描由主键覆盖（分页/补拉/未读 count）。
-- at 索引仅用于「可选运维清理」与审计的边界扫描；v4 默认全量保留，正常路径不删消息。
CREATE INDEX idx_messages_at ON messages(at);
CREATE INDEX idx_messages_conv_at ON messages(conversation_id, at);

-- 客户端幂等键（替代旧实现进程内 seen Map，重启不失效；草案 §4.3）：
-- 幂等域 = (principal, clientMsgId)：app 的 principal=accountId、harness=harnessId；
-- 另绑定会话与体摘要 body_hash（同 clientMsgId 不同会话/体 → 409 idempotency_conflict）。
-- 先 INSERT 占键，唯一冲突即判重复并返回首次写入的 message（见文档 §6.1）；
-- clientMsgId 必填、1–64 个 [A-Za-z0-9_-]；窗口默认 ≥10 分钟，过期行由清理任务删除。
CREATE TABLE idempotency_keys (
  principal_kind  TEXT NOT NULL CHECK (principal_kind IN ('account','harness')),
  principal_id    TEXT NOT NULL,                     -- accountId 或 harnessId
  client_msg_id   TEXT NOT NULL,                     -- 客户端生成、不透明
  account_id      TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  conversation_id TEXT NOT NULL,
  body_hash       TEXT NOT NULL,                     -- sha256(canonical(text,attachments,mentions,replyTo)) hex
  message_id      TEXT NOT NULL,
  seq             INTEGER NOT NULL,
  created_at      INTEGER NOT NULL,
  expires_at      INTEGER NOT NULL,                  -- created_at + 10min
  PRIMARY KEY (principal_kind, principal_id, client_msg_id),
  FOREIGN KEY (conversation_id, seq) REFERENCES messages(conversation_id, seq) ON DELETE CASCADE,
  CHECK (principal_kind <> 'account' OR principal_id = account_id),
  CHECK (length(body_hash) = 64 AND body_hash NOT GLOB '*[^0-9a-f]*'),
  CHECK (length(client_msg_id) BETWEEN 1 AND 64),
  CHECK (client_msg_id NOT GLOB '*[^A-Za-z0-9_-]*'),
  CHECK (expires_at > created_at)
) WITHOUT ROWID;
CREATE INDEX idx_idempotency_expires ON idempotency_keys(expires_at);
CREATE INDEX idx_idempotency_account ON idempotency_keys(account_id);
CREATE INDEX idx_idempotency_conv ON idempotency_keys(conversation_id, seq);

-- 已读游标：每 account+device+conversation 一行（草案 §4.6）。
-- **未读不用 last_seq - seq 相减**：按消息行精确 count（见文档 §5.2/§6.3），
-- 本表只保存 readSeq；新设备首次登录初始化 readSeq=last_seq。
CREATE TABLE cursors (
  account_id      TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  device_id       TEXT NOT NULL,
  conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
  seq             INTEGER NOT NULL DEFAULT 0 CHECK (seq >= 0),   -- readSeq（单调不回退）
  updated_at      INTEGER NOT NULL,
  PRIMARY KEY (account_id, device_id, conversation_id),
  FOREIGN KEY (account_id, device_id) REFERENCES devices(account_id, id) ON DELETE CASCADE
) WITHOUT ROWID;

-- harness 入站游标（草案 §8.5 `POST /harnesses/{id}/ack`）：
-- acked_seq = MAX(旧值, seq)，单调不回退；不触发重投、不删除消息、不影响人类设备未读；
-- 仅用于运维观测与重连自检（`GET /harnesses/{id}/acks`），未 ack 不阻塞投递。
CREATE TABLE harness_acks (
  harness_id      TEXT NOT NULL REFERENCES harnesses(id) ON DELETE CASCADE,
  conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
  acked_seq       INTEGER NOT NULL CHECK (acked_seq >= 0),
  acked_at        INTEGER NOT NULL,
  PRIMARY KEY (harness_id, conversation_id)
) WITHOUT ROWID;
CREATE INDEX idx_harness_acks_conversation ON harness_acks(conversation_id);


-- ============================================================================
-- 6. 聊天附件 / 网盘 / 消息-文件引用（对齐草案 §9）
-- ============================================================================

-- 聊天附件元数据（草案 §9.2）。blob 在 dataDir/files/<id>。
-- 协议状态映射（与 S5 对齐）：
--   storage_area='buffer'    ↔ pending：上传后计量、TTL 60 min（expires_at = created_at + 60min），可取消；
--   storage_area='permanent' ↔ attached：绑定消息后永久计量，随消息生命周期回收，expires_at=NULL。
-- 引用关系权威表 = message_attachments（B12）；ref_count 为同事务维护的派生冗余，仅供观测/快速筛选。
-- 账号配额 1 GiB（SUM(size) 覆盖索引，不建 quota_usage 表，见文档 §5.7/§6.7）；单文件 100 MiB。
-- scope 为 v3 遗留列（x-file-scope 原样存），v4 协议不输出，P2 清理时可迁移删除。
CREATE TABLE files (
  id                TEXT PRIMARY KEY,                -- 32 位小写 hex（沿用旧 v3 文件 id 契约）
  owner_account_id  TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  name              TEXT NOT NULL,
  size              INTEGER NOT NULL CHECK (size >= 0),
  mime              TEXT NOT NULL,
  duration_ms       INTEGER,                         -- 语音时长毫秒（MessageAttachment.durationMs）
  storage_area      TEXT NOT NULL CHECK (storage_area IN ('permanent','buffer')),
  scope             TEXT,                            -- v3 遗留，v4 不输出
  ref_count         INTEGER NOT NULL DEFAULT 0 CHECK (ref_count >= 0),
  created_at        INTEGER NOT NULL,
  expires_at        INTEGER,                         -- buffer=pending 的到期时间（created_at+60min）
  downloaded_at     INTEGER,
  deleted_at        INTEGER,                         -- GC 标记（先标记后删 blob，可重入）
  CHECK (length(id) = 32 AND id NOT GLOB '*[^0-9a-f]*'),
  CHECK (storage_area = 'permanent' OR expires_at IS NOT NULL)
);
CREATE INDEX idx_files_owner   ON files(owner_account_id, created_at DESC);
CREATE INDEX idx_files_owner_size ON files(owner_account_id, size) WHERE deleted_at IS NULL;
CREATE INDEX idx_files_expires ON files(expires_at) WHERE expires_at IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX idx_files_orphan  ON files(created_at) WHERE ref_count = 0 AND deleted_at IS NULL;

-- 网盘文件夹：沿用旧 drive.db 表/列/索引名（audit/06 §4.4），便于按旧契约核对；
-- parent_id 无环由应用层保证（防环检查），删除子树时先搬移或自底向上删。
CREATE TABLE drive_folders (
  id         TEXT PRIMARY KEY,
  account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  name       TEXT NOT NULL,
  parent_id  TEXT REFERENCES drive_folders(id) ON DELETE RESTRICT,
  created_at INTEGER NOT NULL,
  CHECK (parent_id IS NULL OR parent_id <> id)
);
CREATE INDEX idx_drive_folders_parent ON drive_folders(account_id, parent_id, created_at);

-- 网盘文件元数据（草案 §9.3）；分页键 (created_at DESC, id DESC)。
-- uploader_role：v4 为 app|harness（旧 v3 值 bridge 不再使用）；uploader = accountId 或 agentId。
-- 账号网盘配额 1 GiB、单文件 100 MiB（草案 §9.4）；配额用 SUM(size) 覆盖索引，不建 quota_usage 表。
CREATE TABLE drive_files (
  id            TEXT PRIMARY KEY,
  account_id    TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  folder_id     TEXT REFERENCES drive_folders(id) ON DELETE SET NULL,
  name          TEXT NOT NULL,
  mime          TEXT NOT NULL,
  size          INTEGER NOT NULL CHECK (size >= 0),
  uploader      TEXT NOT NULL,                       -- accountId 或 agentId（由 role 决定）
  uploader_role TEXT NOT NULL CHECK (uploader_role IN ('app','harness')),
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL,
  CHECK (length(id) = 32 AND id NOT GLOB '*[^0-9a-f]*')
);
CREATE INDEX idx_drive_files_folder ON drive_files(account_id, folder_id, created_at DESC, id);
CREATE INDEX idx_drive_files_name   ON drive_files(account_id, name);
CREATE INDEX idx_drive_files_owner_size ON drive_files(account_id, size);

-- 消息 → 文件引用表（B12；草案 §9.2/§9.3），S4 下载授权与 S5 文件域共同依赖：
--   kind='chat'  → file_id 指向 files（发送事务内绑定 pending→attached，并回填元信息）；
--   kind='drive' → file_id 指向 drive_files（网盘分享：只引用不复制字节、不占接收方配额）。
-- file_id 为**多态引用**（files / drive_files 两个命名空间，两者 id 均为 32 hex），故不建外键；
-- 存在性/属主/可见性由 store 层在同一事务内校验（见文档 §6.1）。
-- 下载授权（S4 §5.7）：属主账号，或「(conversation_id) 会话的当前成员」——走 (conversation_id,file_id) 索引。
-- 属主删除字节后旧消息元信息保留，接收方下载 404 not_found（草案 §9.3）。
CREATE TABLE message_attachments (
  kind            TEXT NOT NULL CHECK (kind IN ('chat','drive')),
  file_id         TEXT NOT NULL,                     -- files.id 或 drive_files.id（按 kind 解释）
  message_id      TEXT NOT NULL,
  conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
  position        INTEGER NOT NULL CHECK (position BETWEEN 0 AND 9),   -- 消息内顺序 0..9（≤10 个）
  PRIMARY KEY (file_id, message_id),
  FOREIGN KEY (message_id) REFERENCES messages(message_id) ON DELETE CASCADE
) WITHOUT ROWID;
-- 同一条消息内 position 唯一（客户端提交顺序即 position；重复 file_id 由主键兜底）。
CREATE UNIQUE INDEX ux_message_attachments_position ON message_attachments(message_id, position);
-- 下载授权 / 会话级附件审计主索引。
CREATE INDEX idx_message_attachments_conv_file ON message_attachments(conversation_id, file_id);


-- ============================================================================
-- 7. 审计日志（保留策略见文档 §7.2；不建外键，账号删除后仍可保留）
-- ============================================================================

CREATE TABLE audit_log (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  at               INTEGER NOT NULL,
  actor_kind       TEXT NOT NULL DEFAULT 'system'
                   CHECK (actor_kind IN ('account','harness','admin','system')),
  actor_account_id TEXT,
  actor_device_id  TEXT,
  action           TEXT NOT NULL,                    -- snake_case，如 friend.request / device.revoke
  target_kind      TEXT,                             -- account/device/agent/conversation/message/file
  target_id        TEXT,
  result           TEXT NOT NULL DEFAULT 'ok' CHECK (result IN ('ok','denied','error')),
  detail_json      TEXT,                             -- 脱敏后的细节；禁止写 token/密码/消息正文
  ip               TEXT
);
CREATE INDEX idx_audit_log_at     ON audit_log(at);
CREATE INDEX idx_audit_log_actor  ON audit_log(actor_account_id, at);
CREATE INDEX idx_audit_log_target ON audit_log(target_kind, target_id, at);


-- ============================================================================
-- 8. 种子数据与版本号
-- ============================================================================

-- 号段起点：d1/a1/h1/c1/fr1/m1/i1/dr1；群沿用旧号段习惯从 g20000001 起（详见文档 §4.3）。
-- accountId 不发号（CSPRNG 随机），故没有 account 行。
-- updated_at = 0 表示尚未分配过（首次分配时写入真实毫秒时间）。
INSERT OR IGNORE INTO id_sequences (name, next_value, updated_at) VALUES
  ('device',         1,        0),
  ('agent',          1,        0),
  ('harness',        1,        0),
  ('conversation',   1,        0),
  ('group',          20000001, 0),
  ('friend_request', 1,        0),
  ('message',        1,        0),
  ('invite',         1,        0),
  ('device_request', 1,        0);

-- 结构 rev 初值：v4 冻结为全局单行（草案 §6）。
INSERT OR IGNORE INTO revs (name, value, updated_at) VALUES ('global', 0, 0);

-- 迁移审计：本脚本即 v4 新基线（旧 v1/v2/v3 库不迁移，停服清库重建）。
INSERT OR IGNORE INTO schema_migrations (version, name, applied_at) VALUES (4, 'schema-v4', 0);
PRAGMA user_version = 4;


-- ============================================================================
-- 旧库处理（v4 不提供迁移）
-- ----------------------------------------------------------------------------
-- 登录系统 v0.4 用客户端恢复公钥替代 recoveryCode，并引入 device_roles/device_requests；
-- 旧账号数据无法映射，正式环境与开发机均按「清库重建」处理：
--   1. 停服；
--   2. 删除 dataDir 内 pod-server.sqlite、pod-server.sqlite-wal、pod-server.sqlite-shm；
--   3. 作废全部旧备份（旧库 user_version=2 的备份不得恢复）；
--   4. 重新启动服务（本脚本建 schema v4），客户端删除本地 session/token/DPAPI/DB 后重新注册；
--   5. 旧 accountId/recoveryCode/设备密钥全部失效，不得人工找回。
-- 迁移器读到 user_version=1/2 会拒绝启动并提示清库。
-- ============================================================================
