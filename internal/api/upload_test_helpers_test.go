package api

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/drive"
	"pod-server-go/internal/files"
	"pod-server-go/internal/store"
)

// uploadAPITestEnv 在 m4HarnessEnv（真实 auth + app 账号 + h1/a1/a2）上装配真实 Files/Drive/Conv/Message
// 服务与完整 api.Server（httptest 内直接调 handler；无真实端口）。上传/限流测试共用的环境。
type uploadAPITestEnv struct {
	*m4HarnessEnv
	filesSvc *files.Service
	driveSvc *drive.Service
	dataDir  string
	fileCfg  files.Config
}

func newUploadAPITestEnv(t *testing.T) *uploadAPITestEnv {
	return newUploadAPITestEnvWith(t, nil, nil)
}

// newUploadAPITestEnvWith 可改 files.Config（时钟/配额/TTL）并注入共享 UploadLimiter。
func newUploadAPITestEnvWith(t *testing.T, mutate func(*files.Config), limiter *UploadLimiter) *uploadAPITestEnv {
	t.Helper()
	world := newM4HarnessEnv(t)
	dataDir := t.TempDir()
	logger := slog.New(slog.DiscardHandler)
	fileCfg := files.Config{
		DataDir: dataDir, FileMaxBytes: 1 << 20, QuotaBytes: 4 << 20,
		PendingTTL: time.Hour, Logger: logger,
	}
	if mutate != nil {
		mutate(&fileCfg)
	}
	fsSvc, err := files.NewService(fileCfg, store.NewFilesRepo(world.db))
	if err != nil {
		t.Fatalf("files.NewService: %v", err)
	}
	driveCfg := drive.Config{
		DataDir: dataDir, FileMaxBytes: 1 << 20, QuotaBytes: 4 << 20,
		DefaultListLimit: 50, MaxListLimit: 200, Logger: logger, Now: fileCfg.Now,
	}
	driveSvc, err := drive.NewService(driveCfg, store.NewDriveRepo(world.db), NewChatAttachmentSource(fsSvc))
	if err != nil {
		t.Fatalf("drive.NewService: %v", err)
	}
	repo := store.NewRepo(world.db)
	conversations := domain.NewConversationService(repo, repo)
	messages := domain.NewMessageService(repo, repo, repo, repo)
	server, err := New(Options{
		Config: config.Config{ServerName: "Pod Relay", Registration: config.Registration{Mode: config.ModeOpen}},
		Logger: logger,
		Deps: Deps{
			Auth: AuthDeps{Service: world.service},
			Conv: ConvDeps{Conversations: conversations, Messages: messages},
			Files: FilesDeps{
				Files: fsSvc, Drive: driveSvc, Logger: logger, Now: fileCfg.Now, UploadLimiter: limiter,
			},
		},
	})
	if err != nil {
		t.Fatalf("api.New(upload): %v", err)
	}
	world.m4APITestEnv.v4APITestEnv.handler = server.Handler()
	return &uploadAPITestEnv{m4HarnessEnv: world, filesSvc: fsSvc, driveSvc: driveSvc, dataDir: dataDir, fileCfg: fileCfg}
}

// doUploadRaw 发一个原样字节上传请求（可设任意 header 多值；ContentLength 由 bytes.Reader 推导）。
func (e *uploadAPITestEnv) doUploadRaw(t *testing.T, method, path, token string, body []byte, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, bytes.NewReader(body))
	request.ContentLength = int64(len(body))
	request.Header.Set("Authorization", "Bearer "+token)
	for key, values := range header {
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	recorder := httptest.NewRecorder()
	e.handler.ServeHTTP(recorder, request)
	return recorder
}

// uploadTestAttachment 发 POST /attachments（name 为空则不设 X-File-Name；uploadID 为空则不设 X-Upload-Id）。
func (e *uploadAPITestEnv) uploadTestAttachment(t *testing.T, token, name, uploadID string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	header := make(http.Header)
	if name != "" {
		header.Set("X-File-Name", name)
	}
	if uploadID != "" {
		header.Set("X-Upload-Id", uploadID)
	}
	return e.doUploadRaw(t, http.MethodPost, "/attachments", token, body, header)
}

func (e *uploadAPITestEnv) uploadTestDrive(t *testing.T, token, name string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	header := make(http.Header)
	if name != "" {
		header.Set("X-File-Name", name)
	}
	return e.doUploadRaw(t, http.MethodPost, "/drive/files", token, body, header)
}

func uploadTestFile(t *testing.T, rec *httptest.ResponseRecorder) (map[string]any, map[string]any) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("上传应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	payload := decodeMap(t, rec)
	file, _ := payload["file"].(map[string]any)
	usage, _ := payload["usage"].(map[string]any)
	if file == nil || usage == nil {
		t.Fatalf("上传响应缺 file/usage: %s", rec.Body.String())
	}
	return file, usage
}

// uploadTestUsage 读取 /attachments/usage 的 usage map。
func (e *uploadAPITestEnv) uploadTestUsage(t *testing.T) map[string]any {
	t.Helper()
	rec := e.doJSON(t, http.MethodGet, "/attachments/usage", nil, bearer(e.account.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /attachments/usage 应 200: %d %s", rec.Code, rec.Body.String())
	}
	usage, _ := decodeMap(t, rec)["usage"].(map[string]any)
	return usage
}
