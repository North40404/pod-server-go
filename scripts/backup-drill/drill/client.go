// 本文件是演练用的协议客户端：只实现 S5 §5 演练需要的端点（认证、会话/消息、附件、网盘、健康检查），
// 与 v0.2.0-p1-batch2 的 api/router.go 路由一一对应。
//
// 说明：登录签名复用 internal/auth 的 canonical/编解码实现（与线上客户端冻结口径一致），
// 演练进程只读使用服务端代码，不修改任何业务实现。
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"pod-server-go/internal/auth"
)

// apiClient 封装演练用的 HTTP 客户端（可并发使用；token 为只读）。
type apiClient struct {
	baseURL string
	token   string
	client  *http.Client
}

// newHTTPClient 返回共享 HTTP 客户端（本机环回、最大 1 MiB 级上传，30s 超时足够）。
func newHTTPClient() *http.Client {
	return &http.Client{Timeout: 30 * time.Second}
}

// newAPIClient 构造指向某个实例的客户端。
func newAPIClient(baseURL string, transport *http.Client) *apiClient {
	return &apiClient{baseURL: baseURL, client: transport}
}

// call 发送一次请求：payload 非 nil 时按 JSON 编码；返回状态码与原始响应体。
func (c *apiClient) call(method, path string, payload any, extraHeaders map[string]string) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("序列化请求 %s 失败: %w", path, err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	request, err := http.NewRequestWithContext(context.Background(), method, c.baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	for name, value := range extraHeaders {
		request.Header.Set(name, value)
	}
	response, err := c.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, body, nil
}

// callJSON 发送 JSON 请求并解析响应；状态非 200 时返回带响应体的错误。
func (c *apiClient) callJSON(method, path string, payload any, out any) error {
	status, body, err := c.call(method, path, payload, nil)
	if err != nil {
		return fmt.Errorf("%s %s 请求失败: %w", method, path, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("%s %s 状态 %d: %s", method, path, status, truncate(string(body), 500))
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s %s 响应解析失败: %w; body=%s", method, path, err, truncate(string(body), 500))
	}
	return nil
}

// getJSON 发送 GET 并在 200 时解析 JSON（非 200 不解析，交由调用方按状态判定）。
func (c *apiClient) getJSON(path string, out any) (int, []byte, error) {
	status, body, err := c.call(http.MethodGet, path, nil, nil)
	if err != nil {
		return status, body, err
	}
	if status == http.StatusOK && out != nil {
		if jsonErr := json.Unmarshal(body, out); jsonErr != nil {
			return status, body, fmt.Errorf("GET %s 响应解析失败: %w; body=%s", path, jsonErr, truncate(string(body), 400))
		}
	}
	return status, body, nil
}

// uploadRaw 发送裸字节上传（附件/网盘），返回响应体与状态。
func (c *apiClient) uploadRaw(path string, data []byte, headers map[string]string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, c.baseURL+path, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/octet-stream")
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := c.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, body, nil
}

// downloadRaw 下载字节（附件/网盘），返回状态与内容。
func (c *apiClient) downloadRaw(path string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return 0, nil, err
	}
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	response, err := c.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 16<<20))
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, body, nil
}

// ---------------------------------------------------------------------------
// 响应 DTO（只取演练需要的字段，camelCase 与协议一致）
// ---------------------------------------------------------------------------

type registerResponse struct {
	OK        bool   `json:"ok"`
	AccountID string `json:"accountId"`
	DeviceID  string `json:"deviceId"`
	Token     string `json:"token"`
}

type challengeResponse struct {
	OK    bool   `json:"ok"`
	Nonce string `json:"nonce"`
	At    int64  `json:"at"`
}

type loginResponse struct {
	OK       bool   `json:"ok"`
	Token    string `json:"token"`
	DeviceID string `json:"deviceId"`
}

type meResponse struct {
	OK      bool `json:"ok"`
	Account struct {
		AccountID string `json:"accountId"`
		Nickname  string `json:"nickname"`
	} `json:"account"`
}

type conversationResponse struct {
	OK           bool `json:"ok"`
	Created      bool `json:"created"`
	Conversation struct {
		ConversationID string `json:"conversationId"`
		Type           string `json:"type"`
		LastSeq        int64  `json:"lastSeq"`
	} `json:"conversation"`
}

type sendMessageResponse struct {
	OK        bool `json:"ok"`
	Duplicate bool `json:"duplicate"`
	Message   struct {
		MessageID      string `json:"messageId"`
		ConversationID string `json:"conversationId"`
		Seq            int64  `json:"seq"`
	} `json:"message"`
}

type messagesResponse struct {
	OK             bool   `json:"ok"`
	ConversationID string `json:"conversationId"`
	Messages       []struct {
		MessageID   string `json:"messageId"`
		Seq         int64  `json:"seq"`
		Text        string `json:"text"`
		Attachments []struct {
			Kind string `json:"kind"`
			ID   string `json:"id"`
			Name string `json:"name"`
			Size int64  `json:"size"`
		} `json:"attachments"`
	} `json:"messages"`
	HasMore bool   `json:"hasMore"`
	HeadSeq *int64 `json:"headSeq"`
	TailSeq *int64 `json:"tailSeq"`
	LastSeq int64  `json:"lastSeq"`
}

type uploadResponse struct {
	OK   bool `json:"ok"`
	File struct {
		ID     string `json:"id"`
		Name   string `json:"name"`
		Size   int64  `json:"size"`
		Status string `json:"status"`
	} `json:"file"`
	Usage struct {
		UsedBytes  int64 `json:"usedBytes"`
		QuotaBytes int64 `json:"quotaBytes"`
		FileCount  int64 `json:"fileCount"`
	} `json:"usage"`
}

type usageResponse struct {
	OK    bool `json:"ok"`
	Usage struct {
		UsedBytes  int64 `json:"usedBytes"`
		QuotaBytes int64 `json:"quotaBytes"`
		FileCount  int64 `json:"fileCount"`
	} `json:"usage"`
}

type folderResponse struct {
	OK     bool `json:"ok"`
	Folder struct {
		ID       string  `json:"id"`
		Name     string  `json:"name"`
		ParentID *string `json:"parentId"`
	} `json:"folder"`
}

type driveListResponse struct {
	OK      bool `json:"ok"`
	Folders []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"folders"`
	Files []struct {
		ID       string  `json:"id"`
		Name     string  `json:"name"`
		Size     int64   `json:"size"`
		FolderID *string `json:"folderId"`
	} `json:"files"`
	Usage struct {
		UsedBytes  int64 `json:"usedBytes"`
		QuotaBytes int64 `json:"quotaBytes"`
		FileCount  int64 `json:"fileCount"`
	} `json:"usage"`
	NextCursor *string `json:"nextCursor"`
}

type infoResponse struct {
	OK       bool   `json:"ok"`
	Protocol int    `json:"protocol"`
	Name     string `json:"name"`
	Version  string `json:"version"`
}

// ---------------------------------------------------------------------------
// 认证助手（注册 / 挑战-签名登录）
// ---------------------------------------------------------------------------

// registerAccount 注册演练账号并返回凭证；同时返回设备私钥（恢复后重新登录用）。
// 账号系统 v0.3：注册请求没有 username，accountId 由服务端随机生成；nickname 由参数指定；
// 设备名由服务端按 platform 分配（客户端不再上传 name）。
func registerAccount(client *apiClient, nickname, password string) (registerResponse, ed25519.PrivateKey, error) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		return registerResponse{}, nil, fmt.Errorf("生成 ed25519 设备密钥失败: %w", err)
	}
	payload := map[string]any{
		"password":   password,
		"nickname":   nickname,
		"inviteCode": "",
		"device": map[string]any{
			"pubkey":   auth.EncodePublicKey(publicKey),
			"platform": "windows",
		},
	}
	var response registerResponse
	if err := client.callJSON(http.MethodPost, "/auth/register", payload, &response); err != nil {
		return registerResponse{}, nil, err
	}
	return response, privateKey, nil
}

// loginWithDeviceKey 走完整「challenge → ed25519 签名 → login」链路，返回新 token。
func loginWithDeviceKey(client *apiClient, accountID, deviceID string, privateKey ed25519.PrivateKey) (loginResponse, error) {
	var challenge challengeResponse
	if err := client.callJSON(http.MethodPost, "/auth/challenge", map[string]any{
		"accountId": accountID,
		"deviceId":  deviceID,
	}, &challenge); err != nil {
		return loginResponse{}, err
	}
	signature := auth.SignLogin(privateKey, accountID, deviceID, challenge.Nonce, challenge.At)
	var response loginResponse
	if err := client.callJSON(http.MethodPost, "/auth/login", map[string]any{
		"accountId": accountID,
		"deviceId":  deviceID,
		"nonce":     challenge.Nonce,
		"at":        challenge.At,
		"signature": signature,
		"role":      "app",
	}, &response); err != nil {
		return loginResponse{}, err
	}
	return response, nil
}

// ---------------------------------------------------------------------------
// 业务助手（会话/消息/附件/网盘）
// ---------------------------------------------------------------------------

// createDMAgentConversation 创建/复用 (account, agent) 私聊。
func createDMAgentConversation(client *apiClient, agentID string) (conversationResponse, error) {
	var response conversationResponse
	err := client.callJSON(http.MethodPost, "/conversations", map[string]any{
		"type":    "dm_agent",
		"agentId": agentID,
	}, &response)
	return response, err
}

// sendTextMessage 发送纯文本消息。
func sendTextMessage(client *apiClient, conversationID, clientMsgID, text string) (sendMessageResponse, error) {
	var response sendMessageResponse
	err := client.callJSON(http.MethodPost, "/conversations/"+conversationID+"/messages", map[string]any{
		"clientMsgId": clientMsgID,
		"text":        text,
	}, &response)
	return response, err
}

// sendAttachmentMessage 发送带附件引用的消息（kind: chat|drive）。
func sendAttachmentMessage(client *apiClient, conversationID, clientMsgID string, refs []map[string]any) (sendMessageResponse, error) {
	var response sendMessageResponse
	err := client.callJSON(http.MethodPost, "/conversations/"+conversationID+"/messages", map[string]any{
		"clientMsgId": clientMsgID,
		"attachments": refs,
	}, &response)
	return response, err
}

// listMessages 拉取消息页（limit 上限 200）。
func listMessages(client *apiClient, conversationID string, limit int) (messagesResponse, error) {
	var response messagesResponse
	err := client.callJSON(http.MethodGet,
		fmt.Sprintf("/conversations/%s/messages?limit=%d", conversationID, limit), nil, &response)
	return response, err
}

// uploadAttachment 上传聊天附件（裸字节 + X-File-Name）。
func uploadAttachment(client *apiClient, name string, data []byte) (uploadResponse, error) {
	status, body, err := client.uploadRaw("/attachments", data, map[string]string{"X-File-Name": name})
	if err != nil {
		return uploadResponse{}, err
	}
	if status != http.StatusOK {
		return uploadResponse{}, fmt.Errorf("上传附件 %s 状态 %d: %s", name, status, truncate(string(body), 400))
	}
	var response uploadResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return uploadResponse{}, fmt.Errorf("上传附件 %s 响应解析失败: %w", name, err)
	}
	return response, nil
}

// uploadDriveFile 上传网盘文件（裸字节 + X-File-Name[+X-Folder-Id]）。
func uploadDriveFile(client *apiClient, name string, data []byte, folderID string) (uploadResponse, error) {
	headers := map[string]string{"X-File-Name": name}
	if folderID != "" {
		headers["X-Folder-Id"] = folderID
	}
	status, body, err := client.uploadRaw("/drive/files", data, headers)
	if err != nil {
		return uploadResponse{}, err
	}
	if status != http.StatusOK {
		return uploadResponse{}, fmt.Errorf("上传网盘文件 %s 状态 %d: %s", name, status, truncate(string(body), 400))
	}
	var response uploadResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return uploadResponse{}, fmt.Errorf("上传网盘文件 %s 响应解析失败: %w", name, err)
	}
	return response, nil
}

// createDriveFolder 创建网盘文件夹。
func createDriveFolder(client *apiClient, name string) (folderResponse, error) {
	var response folderResponse
	err := client.callJSON(http.MethodPost, "/drive/folders", map[string]any{"name": name}, &response)
	return response, err
}

// listDrive 拉取网盘根列表（limit 上限 200）。
func listDrive(client *apiClient, limit int) (driveListResponse, error) {
	var response driveListResponse
	err := client.callJSON(http.MethodGet, fmt.Sprintf("/drive?limit=%d", limit), nil, &response)
	return response, err
}

// attachmentUsage 读取聊天附件用量。
func attachmentUsage(client *apiClient) (usageResponse, error) {
	var response usageResponse
	err := client.callJSON(http.MethodGet, "/attachments/usage", nil, &response)
	return response, err
}

// driveUsage 读取网盘用量。
func driveUsage(client *apiClient) (usageResponse, error) {
	var response usageResponse
	err := client.callJSON(http.MethodGet, "/drive/usage", nil, &response)
	return response, err
}
