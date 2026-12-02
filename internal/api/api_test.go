package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"

	"github.com/mnemosyne-ai-systems/mneme/internal/service"
	"github.com/mnemosyne-ai-systems/mneme/pkg/messagebus"
	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
	"github.com/mnemosyne-ai-systems/mneme/pkg/storage"
)

type stubReader struct {
	profile map[string]string
	err     error
}

func (s stubReader) GetProfile(context.Context, string, string, string) (map[string]string, error) {
	return s.profile, s.err
}

func newTestServer(reader ProfileReader) (http.Handler, *messagebus.MemoryBus) {
	bus := messagebus.NewMemoryBus()
	ingest := service.NewIngestService(bus, service.Topics{History: "h", Traces: "t", Memory: "m"})
	return NewRouter(RouterOptions{
		History:        NewHistoryHandler(ingest, nil, nil, nil),
		Traces:         NewTracesHandler(ingest),
		Memory:         NewMemoryHandler(ingest, reader),
		Health:         NewHealthHandler(),
		MetricsEnabled: true,
	}), bus
}

func doJSON(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestHealthEndpoint(t *testing.T) {
	h, _ := newTestServer(nil)
	rr := doJSON(t, h, http.MethodGet, "/health", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	var body map[string]string
	_ = json.Unmarshal(rr.Body.Bytes(), &body)
	if body["status"] != "ok" {
		t.Errorf("body = %v", body)
	}
}

func TestReadyEndpoint(t *testing.T) {
	okChecker := CheckerFunc{CheckName: "redis", Fn: func(context.Context) error { return nil }}
	badChecker := CheckerFunc{CheckName: "ch", Fn: func(context.Context) error { return errors.New("down") }}

	h := NewRouter(RouterOptions{Health: NewHealthHandler(okChecker)})
	if rr := doJSON(t, h, http.MethodGet, "/ready", "", nil); rr.Code != http.StatusOK {
		t.Errorf("status = %d", rr.Code)
	}

	h2 := NewRouter(RouterOptions{Health: NewHealthHandler(okChecker, badChecker)})
	rr := doJSON(t, h2, http.MethodGet, "/ready", "", nil)
	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d", rr.Code)
	}
	var body map[string]interface{}
	_ = json.Unmarshal(rr.Body.Bytes(), &body)
	if body["status"] != "degraded" {
		t.Errorf("body = %v", body)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	h, _ := newTestServer(nil)
	rr := doJSON(t, h, http.MethodGet, "/metrics", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "mnemosyne_mneme_") {
		t.Error("metrics output missing mneme metrics")
	}
}

func TestPostHistoryAccepted(t *testing.T) {
	h, bus := newTestServer(nil)
	body := `{"session_id":"s1","user_id":"u1","role":"user","content":"hello","model_name":"gpt"}`
	rr := doJSON(t, h, http.MethodPost, "/api/v1/history", body, map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	msgs := bus.Messages("h")
	if len(msgs) != 1 {
		t.Fatalf("published = %d", len(msgs))
	}
	var out models.HistoryMessage
	_ = json.Unmarshal(msgs[0].Payload, &out)
	if out.TenantID != "t1" || out.Content != "hello" {
		t.Errorf("message = %+v", out)
	}
}

func TestPostHistoryValidationErrors(t *testing.T) {
	h, _ := newTestServer(nil)

	// 缺少租户
	rr := doJSON(t, h, http.MethodPost, "/api/v1/history", `{"session_id":"s","role":"user","content":"x"}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("missing tenant status = %d", rr.Code)
	}

	// 非法 JSON
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history", `{bad`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("bad json status = %d", rr.Code)
	}

	// 缺少字段
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history", `{"role":"user","content":"x"}`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("missing session status = %d", rr.Code)
	}
	var resp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if resp.Code != CodeMissingField {
		t.Errorf("code = %d", resp.Code)
	}

	// 非法角色
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history", `{"session_id":"s","role":"bot","content":"x"}`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("bad role status = %d", rr.Code)
	}
}

func TestPostHistoryTenantFromBody(t *testing.T) {
	h, bus := newTestServer(nil)
	body := `{"tenant_id":"tb","session_id":"s","role":"user","content":"x"}`
	rr := doJSON(t, h, http.MethodPost, "/api/v1/history", body, nil)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rr.Code)
	}
	if len(bus.Messages("h")) != 1 {
		t.Error("not published")
	}
}

func TestPostHistoryBatch(t *testing.T) {
	h, bus := newTestServer(nil)

	body := `{"messages":[
		{"session_id":"s1","role":"user","content":"a"},
		{"tenant_id":"t2","session_id":"s2","role":"assistant","content":"b"}
	]}`
	rr := doJSON(t, h, http.MethodPost, "/api/v1/history/batch", body, map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	var resp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	data, _ := resp.Data.(map[string]interface{})
	if data["accepted"] != float64(2) {
		t.Errorf("data = %v", resp.Data)
	}

	msgs := bus.Messages("h")
	if len(msgs) != 2 {
		t.Fatalf("published = %d", len(msgs))
	}
	var first, second models.HistoryMessage
	_ = json.Unmarshal(msgs[0].Payload, &first)
	_ = json.Unmarshal(msgs[1].Payload, &second)
	if first.TenantID != "t1" || first.Content != "a" {
		t.Errorf("first = %+v", first)
	}
	// 头部租户优先于消息自带 tenant_id（与单条接口语义一致）
	if second.TenantID != "t1" || second.SessionID != "s2" {
		t.Errorf("second = %+v", second)
	}

	// 无头部时使用各消息自带的 tenant_id
	h2, bus2 := newTestServer(nil)
	rr2 := doJSON(t, h2, http.MethodPost, "/api/v1/history/batch",
		`{"messages":[{"tenant_id":"ta","session_id":"s","role":"user","content":"a"},{"tenant_id":"tb","session_id":"s","role":"user","content":"b"}]}`,
		nil)
	if rr2.Code != http.StatusAccepted {
		t.Fatalf("no-header status = %d", rr2.Code)
	}
	msgs2 := bus2.Messages("h")
	if len(msgs2) != 2 {
		t.Fatalf("published = %d", len(msgs2))
	}
	var bare models.HistoryMessage
	_ = json.Unmarshal(msgs2[1].Payload, &bare)
	if bare.TenantID != "tb" {
		t.Errorf("bare = %+v", bare)
	}

	// 空批次
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history/batch", `{"messages":[]}`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("empty batch status = %d", rr.Code)
	}

	// 非法 JSON
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history/batch", `{bad`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("bad json status = %d", rr.Code)
	}

	// 缺少租户（无头且消息未带 tenant_id）
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history/batch",
		`{"messages":[{"session_id":"s","role":"user","content":"x"}]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("missing tenant status = %d", rr.Code)
	}

	// 批内校验失败整批拒绝
	before := len(bus.Messages("h"))
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history/batch",
		`{"messages":[{"session_id":"s","role":"user","content":"x"},{"session_id":"s","role":"bot","content":"y"}]}`,
		map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("invalid role status = %d", rr.Code)
	}
	if len(bus.Messages("h")) != before {
		t.Error("rejected batch must not be partially published")
	}

	// 超过批量上限
	over := historyBatchRequest{}
	for i := 0; i < maxBatchMessages+1; i++ {
		over.Messages = append(over.Messages, historyRequest{SessionID: "s", Role: "user", Content: "x"})
	}
	raw, _ := json.Marshal(over)
	rr = doJSON(t, h, http.MethodPost, "/api/v1/history/batch", string(raw), map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("over limit status = %d", rr.Code)
	}
}

func TestPostTraces(t *testing.T) {
	h, bus := newTestServer(nil)
	body := `{"request_id":"r1","session_id":"s","step_type":"tool_call","step_name":"search","duration_ms":12}`
	rr := doJSON(t, h, http.MethodPost, "/api/v1/traces", body, map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	if len(bus.Messages("t")) != 1 {
		t.Error("trace not published")
	}

	rr = doJSON(t, h, http.MethodPost, "/api/v1/traces", `{"request_id":"r","step_type":"bad","step_name":"n"}`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodPost, "/api/v1/traces", `{"request_id":"r"}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("missing tenant status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodPost, "/api/v1/traces", `{`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("bad json status = %d", rr.Code)
	}
}

func TestPostMemoryEvents(t *testing.T) {
	h, bus := newTestServer(nil)
	body := `{"entity_id":"u1","entity_type":"user","event_type":"pref","payload":{"lang":"zh"}}`
	rr := doJSON(t, h, http.MethodPost, "/api/v1/memory/events", body, map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	if len(bus.Messages("m")) != 1 {
		t.Error("event not published")
	}

	rr = doJSON(t, h, http.MethodPost, "/api/v1/memory/events", `{"entity_id":"u"}`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodPost, "/api/v1/memory/events", `{"entity_id":"u"}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("missing tenant status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodPost, "/api/v1/memory/events", `{`, map[string]string{HeaderTenantID: "t"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("bad json status = %d", rr.Code)
	}
}

func TestGetProfile(t *testing.T) {
	h, _ := newTestServer(stubReader{profile: map[string]string{"summary": "likes go"}})
	rr := doJSON(t, h, http.MethodGet, "/api/v1/memory/user/u1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body)
	}
	var resp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	data, _ := resp.Data.(map[string]interface{})
	if data["summary"] != "likes go" {
		t.Errorf("data = %v", resp.Data)
	}

	// 缺少租户
	if rr := doJSON(t, h, http.MethodGet, "/api/v1/memory/user/u1", "", nil); rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d", rr.Code)
	}

	// 未配置 reader
	h2, _ := newTestServer(nil)
	if rr := doJSON(t, h2, http.MethodGet, "/api/v1/memory/user/u1", "", map[string]string{HeaderTenantID: "t"}); rr.Code != http.StatusNotFound {
		t.Errorf("status = %d", rr.Code)
	}

	// 空画像
	h3, _ := newTestServer(stubReader{profile: map[string]string{}})
	if rr := doJSON(t, h3, http.MethodGet, "/api/v1/memory/user/u1", "", map[string]string{HeaderTenantID: "t"}); rr.Code != http.StatusNotFound {
		t.Errorf("status = %d", rr.Code)
	}

	// 读取错误
	h4, _ := newTestServer(stubReader{err: errors.New("boom")})
	if rr := doJSON(t, h4, http.MethodGet, "/api/v1/memory/user/u1", "", map[string]string{HeaderTenantID: "t"}); rr.Code != http.StatusInternalServerError {
		t.Errorf("status = %d", rr.Code)
	}
}

func TestNotFoundAndMethodNotAllowed(t *testing.T) {
	h, _ := newTestServer(nil)
	if rr := doJSON(t, h, http.MethodGet, "/api/v1/nope", "", nil); rr.Code != http.StatusNotFound {
		t.Errorf("status = %d", rr.Code)
	}
	// 顶层路由（非子路由）上的方法不匹配返回 405
	rr := doJSON(t, h, http.MethodPost, "/health", "", nil)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Errorf("status = %d", rr.Code)
	}
	var resp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if resp.Code != CodeBadRequest {
		t.Errorf("code = %d", resp.Code)
	}
}

func TestRecoverMiddleware(t *testing.T) {
	r := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })
	h := RecoverMiddleware(LoggingMiddleware(r))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/x", nil))
	if rr.Code != http.StatusInternalServerError {
		t.Errorf("status = %d", rr.Code)
	}
}

type stubSummaryReader struct {
	summary *models.SessionSummary
	err     error
}

func (s stubSummaryReader) GetSummary(_ context.Context, _, _ string) (*models.SessionSummary, error) {
	return s.summary, s.err
}

func (s stubSummaryReader) CreateSession(_ context.Context, _ *models.SessionSummary) error {
	return nil
}

func newSessionsServer(reader SessionSummaryReader, writer SessionSummaryWriter) http.Handler {
	bus := messagebus.NewMemoryBus()
	ingest := service.NewIngestService(bus, service.Topics{History: "h", Traces: "t", Memory: "m"})
	return NewRouter(RouterOptions{
		History:  NewHistoryHandler(ingest, nil, nil, nil),
		Memory:   NewMemoryHandler(ingest, nil),
		Sessions: NewSessionsHandler(reader, writer),
		Health:   NewHealthHandler(),
	})
}

func TestGetSessionSummary(t *testing.T) {
	summary := &models.SessionSummary{
		SessionID: "s1", TenantID: "t1", UserID: "u1",
		Summary: "讨论了部署方案", MessageCount: 4, Version: 2,
	}
	h := newSessionsServer(stubSummaryReader{summary: summary}, stubSummaryReader{summary: summary})
	rr := doJSON(t, h, http.MethodGet, "/api/v1/sessions/s1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body)
	}
	var resp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	data, _ := resp.Data.(map[string]interface{})
	if data["summary"] != "讨论了部署方案" {
		t.Errorf("data = %v", resp.Data)
	}

	// 缺少租户
	if rr := doJSON(t, h, http.MethodGet, "/api/v1/sessions/s1", "", nil); rr.Code != http.StatusBadRequest {
		t.Errorf("missing tenant status = %d", rr.Code)
	}
	// 未配置 reader
	h2 := NewRouter(RouterOptions{})
	rr2 := doJSON(t, h2, http.MethodGet, "/api/v1/sessions/s1", "", map[string]string{HeaderTenantID: "t"})
	if rr2.Code != http.StatusNotFound {
		t.Errorf("unconfigured status = %d", rr2.Code)
	}
	// 空总结
	h3 := newSessionsServer(stubSummaryReader{summary: nil}, stubSummaryReader{summary: nil})
	if rr := doJSON(t, h3, http.MethodGet, "/api/v1/sessions/s1", "", map[string]string{HeaderTenantID: "t"}); rr.Code != http.StatusNotFound {
		t.Errorf("not found status = %d", rr.Code)
	}
	// 读取错误
	h4 := newSessionsServer(stubSummaryReader{err: errors.New("boom")}, stubSummaryReader{err: errors.New("boom")})
	if rr := doJSON(t, h4, http.MethodGet, "/api/v1/sessions/s1", "", map[string]string{HeaderTenantID: "t"}); rr.Code != http.StatusInternalServerError {
		t.Errorf("error status = %d", rr.Code)
	}
}

type stubUserStore struct {
	profile    map[string]string
	profileErr error
	sessions   []*models.SessionSummary
	sessErr    error
}

func (s stubUserStore) GetProfile(_ context.Context, _, _, _ string) (map[string]string, error) {
	return s.profile, s.profileErr
}

func (s stubUserStore) SaveUserInfo(_ context.Context, _, _ string) error {
	return nil
}

func (s stubUserStore) SaveProfile(_ context.Context, _, _, _ string, _ map[string]string) (int64, error) {
	return 1, nil
}

func (s stubUserStore) ListProfiles(_ context.Context, _, _ string, _ service.ListOptions) ([]*service.EntityProfile, string, error) {
	return nil, "", nil
}

func (s stubUserStore) DeleteProfile(_ context.Context, _, _, _ string) error {
	return nil
}

func (s stubUserStore) PurgeProfile(_ context.Context, _, _, _ string) error {
	return nil
}

func (s stubUserStore) CreateProfile(_ context.Context, _, _, _ string, _ map[string]string) error {
	return nil
}

func (s stubUserStore) SaveSessionInfo(_ context.Context, _, _, _ string, _, _ time.Time) error {
	return nil
}

func (s stubUserStore) ListSessionsByUser(_ context.Context, _, _ string) ([]*models.SessionSummary, error) {
	return s.sessions, s.sessErr
}

func (s stubUserStore) SaveSummary(_ context.Context, _ *models.SessionSummary) (int64, error) {
	return 1, nil
}

func (s stubUserStore) SearchSessions(_ context.Context, _ string, _ service.SessionSearchOptions) ([]*models.SessionSummary, string, error) {
	return s.sessions, "", nil
}

func (s stubUserStore) DeleteSession(_ context.Context, _, _ string) error {
	return nil
}

func (s stubUserStore) PurgeSession(_ context.Context, _, _ string) error {
	return nil
}

func (s stubUserStore) CreateSession(_ context.Context, _ *models.SessionSummary) error {
	return nil
}

func (s stubUserStore) DeleteSessionsByUser(_ context.Context, _, _ string) error {
	return nil
}

func (s stubUserStore) PurgeSessionsByUser(_ context.Context, _, _ string) error {
	return nil
}

func (s stubUserStore) RebuildUsersIndex(_ context.Context, _ string) (int64, error) {
	return 0, nil
}

func (s stubUserStore) RebuildSessionsIndex(_ context.Context, _ string) (int64, error) {
	return 0, nil
}

func (s stubUserStore) GetSummary(_ context.Context, _, _ string) (*models.SessionSummary, error) {
	if len(s.sessions) > 0 {
		return s.sessions[0], nil
	}
	return nil, nil
}

func newUsersServer(store stubUserStore) http.Handler {
	return NewRouter(RouterOptions{
		Users:  NewUsersHandler(store, store),
		Health: NewHealthHandler(),
	})
}

func TestGetUserContext(t *testing.T) {
	sessions := []*models.SessionSummary{
		{SessionID: "s1", TenantID: "t1", UserID: "u1", Summary: "部署方案", MessageCount: 4},
		{SessionID: "s2", TenantID: "t1", UserID: "u1", Summary: "排障", MessageCount: 2},
	}
	h := newUsersServer(stubUserStore{profile: map[string]string{"lang": "zh"}, sessions: sessions})
	rr := doJSON(t, h, http.MethodGet, "/api/v1/users/u1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body)
	}
	var resp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	data, _ := resp.Data.(map[string]interface{})
	if data["user_id"] != "u1" {
		t.Errorf("user_id = %v", data["user_id"])
	}
	prof, _ := data["profile"].(map[string]interface{})
	if prof["lang"] != "zh" {
		t.Errorf("profile = %v", data["profile"])
	}
	sess, _ := data["sessions"].([]interface{})
	if len(sess) != 2 {
		t.Errorf("sessions = %v", data["sessions"])
	}

	// 缺少租户
	if rr := doJSON(t, h, http.MethodGet, "/api/v1/users/u1", "", nil); rr.Code != http.StatusBadRequest {
		t.Errorf("missing tenant status = %d", rr.Code)
	}
	// 既无画像也无会话 → 404
	h2 := newUsersServer(stubUserStore{profile: map[string]string{}, sessions: nil})
	if rr := doJSON(t, h2, http.MethodGet, "/api/v1/users/u1", "", map[string]string{HeaderTenantID: "t"}); rr.Code != http.StatusNotFound {
		t.Errorf("empty status = %d", rr.Code)
	}
}

func TestOpenAPISpecAndDocs(t *testing.T) {
	h := NewRouter(RouterOptions{OpenAPI: NewOpenAPIHandler(), Health: NewHealthHandler()})
	rr := doJSON(t, h, http.MethodGet, "/openapi.json", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rr.Code)
	}
	var spec map[string]interface{}
	if err := json.Unmarshal(rr.Body.Bytes(), &spec); err != nil {
		t.Fatalf("spec not json: %v", err)
	}
	if spec["openapi"] != "3.0.3" {
		t.Errorf("openapi version = %v", spec["openapi"])
	}
	rr = doJSON(t, h, http.MethodGet, "/docs", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("docs status = %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "swagger-ui") {
		t.Error("docs missing swagger-ui")
	}
}

func newAdminServer(h *AdminHandler) http.Handler {
	r := mux.NewRouter()
	h.Register(r)
	return r
}

func TestAdminUserAndSessionLifecycle(t *testing.T) {
	ctx := context.Background()
	profiles := service.NewMemoryProfileStore(nil)
	sessions := service.NewMemorySessionSummaryStore(nil)
	if _, err := profiles.SaveProfile(ctx, "t1", models.EntityTypeUser, "u1", map[string]string{"lang": "zh"}); err != nil {
		t.Fatal(err)
	}
	if _, err := sessions.SaveSummary(ctx, &models.SessionSummary{SessionID: "s1", TenantID: "t1", UserID: "u1", Summary: "部署讨论", MessageCount: 2}); err != nil {
		t.Fatal(err)
	}

	h := newAdminServer(NewAdminHandler(profiles, sessions, service.NewMemoryAuditStore(), "", nil, nil, nil))

	// 列表用户
	rr := doJSON(t, h, http.MethodGet, "/users", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("list users status = %d", rr.Code)
	}
	var listResp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &listResp)
	if listResp.Data.(map[string]interface{})["count"].(float64) != 1 {
		t.Errorf("user count = %v", listResp.Data)
	}

	// 用户聚合视图
	rr = doJSON(t, h, http.MethodGet, "/users/u1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("get user status = %d", rr.Code)
	}
	var userResp models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &userResp)
	ud := userResp.Data.(map[string]interface{})
	if ud["profile"].(map[string]interface{})["lang"] != "zh" {
		t.Errorf("profile = %v", ud["profile"])
	}
	if float64(len(ud["sessions"].([]interface{}))) != 1 {
		t.Errorf("sessions = %v", ud["sessions"])
	}

	// 会话检索
	rr = doJSON(t, h, http.MethodGet, "/sessions?user_id=u1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("search sessions status = %d", rr.Code)
	}

	// 导出用户（带 Content-Disposition）
	rr = doJSON(t, h, http.MethodGet, "/users/u1/export", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK || !strings.Contains(rr.Header().Get("Content-Disposition"), "attachment") {
		t.Fatalf("export status = %d hdr = %v", rr.Code, rr.Header().Get("Content-Disposition"))
	}

	// 删除用户 → 其画像与会话均清空
	rr = doJSON(t, h, http.MethodDelete, "/users/u1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("delete user status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodGet, "/users/u1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusNotFound {
		t.Errorf("after delete status = %d, want 404", rr.Code)
	}
	rr = doJSON(t, h, http.MethodGet, "/sessions/s1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusNotFound {
		t.Errorf("session after user delete status = %d, want 404", rr.Code)
	}
}

type stubRecentHistory struct {
	msgs []*models.HistoryMessage
}

func (s *stubRecentHistory) Append(_ context.Context, msgs []*models.HistoryMessage) error {
	s.msgs = append(s.msgs, msgs...)
	return nil
}

func (s *stubRecentHistory) Recent(_ context.Context, tenant, sessionID string, limit int) ([]*models.HistoryMessage, error) {
	out := make([]*models.HistoryMessage, 0, len(s.msgs))
	for _, msg := range s.msgs {
		if msg.TenantID == tenant && msg.SessionID == sessionID {
			out = append(out, msg)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}

func TestHistoryBatchWritesRecentHistory(t *testing.T) {
	bus := messagebus.NewMemoryBus()
	ingest := service.NewIngestService(bus, service.Topics{History: "h", Traces: "t", Memory: "m"})
	recent := &stubRecentHistory{}
	h := NewRouter(RouterOptions{
		History: NewHistoryHandler(ingest, nil, nil, recent),
		Health:  NewHealthHandler(),
	})

	body := `{"messages":[
		{"session_id":"s1","user_id":"u1","role":"user","content":"hello"},
		{"session_id":"s1","user_id":"u1","role":"assistant","content":"world"}
	]}`
	rr := doJSON(t, h, http.MethodPost, "/api/v1/history/batch", body, map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	if len(recent.msgs) != 2 {
		t.Fatalf("recent messages = %d, want 2", len(recent.msgs))
	}
	for i, msg := range recent.msgs {
		if msg.MessageID == "" {
			t.Errorf("message %d missing normalized message_id", i)
		}
		if msg.TenantID != "t1" || msg.SessionID != "s1" {
			t.Errorf("message %d = %+v", i, msg)
		}
	}
}

func TestAdminSessionHistoryMergesRecentAndClickHouse(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	sessions := service.NewMemorySessionSummaryStore(nil)
	if err := sessions.SaveSessionInfo(ctx, "t1", "s1", "u1", base, base); err != nil {
		t.Fatal(err)
	}

	ch := storage.NewMockInserter()
	ch.History = []*models.HistoryMessage{
		{MessageID: "m1", TenantID: "t1", SessionID: "s1", UserID: "u1", Role: "user", Content: "one", CreatedAt: base},
		{MessageID: "m2", TenantID: "t1", SessionID: "s1", UserID: "u1", Role: "assistant", Content: "two", CreatedAt: base.Add(time.Minute)},
	}
	// m2 同时存在于 Redis 与 ClickHouse，应去重；m3 尚未落库，应立即可见。
	recent := &stubRecentHistory{msgs: []*models.HistoryMessage{
		{MessageID: "m2", TenantID: "t1", SessionID: "s1", UserID: "u1", Role: "assistant", Content: "two", CreatedAt: base.Add(time.Minute)},
		{MessageID: "m3", TenantID: "t1", SessionID: "s1", UserID: "u1", Role: "user", Content: "three", CreatedAt: base.Add(2 * time.Minute)},
	}}

	h := newAdminServer(NewAdminHandler(nil, sessions, service.NewMemoryAuditStore(), "", nil, ch, recent))
	rr := doJSON(t, h, http.MethodGet, "/sessions/s1/history?limit=10", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	var resp models.APIResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	data := resp.Data.(map[string]interface{})
	history := data["history"].([]interface{})
	if len(history) != 3 {
		t.Fatalf("history len = %d, want 3 (%v)", len(history), history)
	}
	want := []string{"m1", "m2", "m3"}
	for i, item := range history {
		msg := item.(map[string]interface{})
		if msg["message_id"] != want[i] {
			t.Errorf("history[%d].message_id = %v, want %s", i, msg["message_id"], want[i])
		}
	}

	// 默认 offset=0 应返回最新一页，验证刚写入的消息不会因为 ClickHouse 延迟而缺失。
	rr = doJSON(t, h, http.MethodGet, "/sessions/s1/history?limit=1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("limit status = %d body = %s", rr.Code, rr.Body.String())
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	data = resp.Data.(map[string]interface{})
	history = data["history"].([]interface{})
	if len(history) != 1 || history[0].(map[string]interface{})["message_id"] != "m3" {
		t.Fatalf("latest page = %v, want [m3]", history)
	}

	// offset=1 表示跳过最新 1 条，返回上一条。
	rr = doJSON(t, h, http.MethodGet, "/sessions/s1/history?limit=1&offset=1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("offset status = %d body = %s", rr.Code, rr.Body.String())
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	data = resp.Data.(map[string]interface{})
	history = data["history"].([]interface{})
	if len(history) != 1 || history[0].(map[string]interface{})["message_id"] != "m2" {
		t.Fatalf("offset page = %v, want [m2]", history)
	}
}

func TestAdminSessionHistoryWithoutSessionStore(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ch := storage.NewMockInserter()
	ch.History = []*models.HistoryMessage{
		{MessageID: "m1", TenantID: "t1", SessionID: "s1", UserID: "u1", Role: "user", Content: "one", CreatedAt: base},
	}
	recent := &stubRecentHistory{msgs: []*models.HistoryMessage{
		{MessageID: "m2", TenantID: "t1", SessionID: "s1", UserID: "u1", Role: "assistant", Content: "two", CreatedAt: base.Add(time.Minute)},
	}}
	h := newAdminServer(NewAdminHandler(nil, nil, nil, "", nil, ch, recent))

	rr := doJSON(t, h, http.MethodGet, "/sessions/s1/history", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rr.Code, rr.Body.String())
	}
	var resp models.APIResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	data := resp.Data.(map[string]interface{})
	if data["session_id"] != "s1" || data["user_id"] != "u1" {
		t.Errorf("data = %v", data)
	}
	if history := data["history"].([]interface{}); len(history) != 2 {
		t.Errorf("history len = %d, want 2", len(history))
	}

	rr = doJSON(t, h, http.MethodGet, "/sessions/missing/history", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusNotFound {
		t.Errorf("missing session status = %d, want 404", rr.Code)
	}
}

func TestAdminTokenGuard(t *testing.T) {
	profiles := service.NewMemoryProfileStore(nil)
	sessions := service.NewMemorySessionSummaryStore(nil)
	h := newAdminServer(NewAdminHandler(profiles, sessions, service.NewMemoryAuditStore(), "secret", nil, nil, nil))

	// 无令牌 → 401
	rr := doJSON(t, h, http.MethodGet, "/users", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusUnauthorized {
		t.Errorf("no token status = %d, want 401", rr.Code)
	}
	// 带令牌 → 200
	rr = doJSON(t, h, http.MethodGet, "/users", "", map[string]string{HeaderTenantID: "t1", "Authorization": "Bearer secret"})
	if rr.Code != http.StatusOK {
		t.Errorf("with token status = %d, want 200", rr.Code)
	}

	// 导出链接携带查询令牌
	rr = doJSON(t, h, http.MethodGet, "/users/u1/export?token=secret", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Errorf("export with query token status = %d, want 200", rr.Code)
	}
}

func TestAdminCursorSoftDeleteAndAudit(t *testing.T) {
	ctx := context.Background()
	profiles := service.NewMemoryProfileStore(nil)
	sessions := service.NewMemorySessionSummaryStore(nil)
	audit := service.NewMemoryAuditStore()
	h := newAdminServer(NewAdminHandler(profiles, sessions, audit, "", nil, nil, nil))

	// 创建 3 个会话，结束时间递增（用于验证按时间倒序）。
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		s := &models.SessionSummary{
			SessionID: fmt.Sprintf("s%d", i),
			TenantID:  "t1",
			UserID:    "u1",
			Summary:   fmt.Sprintf("session %d", i),
			StartedAt: base.Add(time.Duration(i) * time.Hour),
			EndedAt:   base.Add(time.Duration(i+1) * time.Hour),
		}
		if _, err := sessions.SaveSummary(ctx, s); err != nil {
			t.Fatal(err)
		}
	}

	// 检索分页：limit=2 应返回 next_cursor。
	rr := doJSON(t, h, http.MethodGet, "/sessions?user_id=u1&limit=2", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("search status = %d", rr.Code)
	}
	var r models.APIResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &r)
	d := r.Data.(map[string]interface{})
	page := d["sessions"].([]interface{})
	if len(page) != 2 {
		t.Fatalf("page size = %d, want 2", len(page))
	}
	if d["next_cursor"] == "" || d["next_cursor"] == nil {
		t.Error("expected non-empty next_cursor")
	}
	// 按时间倒序：第一条应为 s2（结束时间最晚）。
	first := page[0].(map[string]interface{})
	if first["session_id"] != "s2" {
		t.Errorf("first session = %v, want s2 (newest)", first["session_id"])
	}
	// 翻页取剩余 1 条。
	rr = doJSON(t, h, http.MethodGet, "/sessions?user_id=u1&limit=2&cursor="+d["next_cursor"].(string), "", map[string]string{HeaderTenantID: "t1"})
	_ = json.Unmarshal(rr.Body.Bytes(), &r)
	if len(r.Data.(map[string]interface{})["sessions"].([]interface{})) != 1 {
		t.Error("second page should have 1 session")
	}

	// 软删除单个会话 → 查询 404，且审计日志记录。
	rr = doJSON(t, h, http.MethodDelete, "/sessions/s1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("delete status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodGet, "/sessions/s1", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusNotFound {
		t.Errorf("soft-deleted session status = %d, want 404", rr.Code)
	}
	// 用户聚合视图不应再包含已软删除的 s1。
	rr = doJSON(t, h, http.MethodGet, "/users/u1", "", map[string]string{HeaderTenantID: "t1"})
	_ = json.Unmarshal(rr.Body.Bytes(), &r)
	remaining := r.Data.(map[string]interface{})["sessions"].([]interface{})
	if len(remaining) != 2 {
		t.Errorf("remaining sessions = %d, want 2 (s1 soft-deleted)", len(remaining))
	}

	// 审计日志：应至少包含一条 delete_session。
	rr = doJSON(t, h, http.MethodGet, "/audit", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("audit status = %d", rr.Code)
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &r)
	entries := r.Data.(map[string]interface{})["audit"].([]interface{})
	if len(entries) == 0 {
		t.Fatal("expected non-empty audit log")
	}
	found := false
	for _, e := range entries {
		if e.(map[string]interface{})["action"] == models.AuditActionDeleteSession {
			found = true
		}
	}
	if !found {
		t.Error("audit log missing delete_session action")
	}

	// 硬删除用户：其剩余会话彻底清除（404）。
	rr = doJSON(t, h, http.MethodDelete, "/users/u1?hard=true", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusOK {
		t.Fatalf("hard delete user status = %d", rr.Code)
	}
	rr = doJSON(t, h, http.MethodGet, "/sessions/s2", "", map[string]string{HeaderTenantID: "t1"})
	if rr.Code != http.StatusNotFound {
		t.Errorf("hard-deleted session status = %d, want 404", rr.Code)
	}
}
