package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type receivedRequest struct {
	header http.Header
	body   []byte
}

type fakeIMServer struct {
	server   *httptest.Server
	mu       sync.Mutex
	requests []receivedRequest
	failNext atomic.Int32
	status   atomic.Int32
	respBody atomic.Value // string
}

func newFakeIMServer(t *testing.T, defaultBody string) *fakeIMServer {
	t.Helper()
	f := &fakeIMServer{}
	f.status.Store(http.StatusOK)
	f.respBody.Store(defaultBody)
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if f.failNext.Load() > 0 {
			f.failNext.Add(-1)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"errcode":-1,"msg":"injected failure","code":-1}`))
			return
		}
		f.mu.Lock()
		f.requests = append(f.requests, receivedRequest{header: r.Header.Clone(), body: raw})
		f.mu.Unlock()
		w.WriteHeader(int(f.status.Load()))
		_, _ = w.Write([]byte(f.respBody.Load().(string)))
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeIMServer) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func (f *fakeIMServer) lastRequest(t *testing.T) receivedRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		t.Fatal("no requests received")
	}
	return f.requests[len(f.requests)-1]
}

func testAdapterConfig(wecomURL, feishuURL string) config {
	return config{
		wecomURL:    wecomURL,
		feishuURL:   feishuURL,
		httpTimeout: time.Second,
		dedupeTTL:   5 * time.Minute,
	}
}

func doPost(t *testing.T, h http.Handler, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAdapterDeliversToBothTargets(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":0,"errmsg":"ok"}`)
	feishu := newFakeIMServer(t, `{"code":0,"msg":"success"}`)
	a, err := newAdapter(testAdapterConfig(wecom.server.URL, feishu.server.URL))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	body := marshalPayload(t, samplePayload())
	rec := doPost(t, a.handler(), body, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if wecom.count() != 1 || feishu.count() != 1 {
		t.Fatalf("requests wecom=%d feishu=%d, want 1 and 1", wecom.count(), feishu.count())
	}
	if ct := wecom.lastRequest(t).header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("wecom Content-Type = %q", ct)
	}
}

func TestAdapterWeComBusinessErrorReturns502(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":93000,"errmsg":"invalid webhook key"}`)
	a, err := newAdapter(testAdapterConfig(wecom.server.URL, ""))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	rec := doPost(t, a.handler(), marshalPayload(t, samplePayload()), nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body = %s", rec.Code, rec.Body.String())
	}
}

func TestAdapterFeishuBusinessErrorReturns502(t *testing.T) {
	feishu := newFakeIMServer(t, `{"code":19024,"msg":"Key Words Not Found"}`)
	a, err := newAdapter(testAdapterConfig("", feishu.server.URL))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	rec := doPost(t, a.handler(), marshalPayload(t, samplePayload()), nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body = %s", rec.Code, rec.Body.String())
	}
}

func TestAdapterFeishuLegacyStatusResponse(t *testing.T) {
	feishu := newFakeIMServer(t, `{"StatusCode":0,"StatusMessage":"success"}`)
	a, err := newAdapter(testAdapterConfig("", feishu.server.URL))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	rec := doPost(t, a.handler(), marshalPayload(t, samplePayload()), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
	}
}

func TestAdapterFeishuSignedRequest(t *testing.T) {
	feishu := newFakeIMServer(t, `{"code":0,"msg":"success"}`)
	cfg := testAdapterConfig("", feishu.server.URL)
	cfg.feishuSignSecret = "test-secret"
	a, err := newAdapter(cfg)
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	rec := doPost(t, a.handler(), marshalPayload(t, samplePayload()), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var sent struct {
		Timestamp string `json:"timestamp"`
		Sign      string `json:"sign"`
	}
	if err := json.Unmarshal(feishu.lastRequest(t).body, &sent); err != nil {
		t.Fatalf("unmarshal sent feishu body: %v", err)
	}
	if sent.Timestamp == "" || sent.Sign == "" {
		t.Fatalf("expected timestamp and sign in feishu request, got %+v", sent)
	}
	if want := feishuSign(sent.Timestamp, "test-secret"); sent.Sign != want {
		t.Errorf("sign = %q, want %q", sent.Sign, want)
	}
}

func TestAdapterVerifiesHMAC(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":0,"errmsg":"ok"}`)
	cfg := testAdapterConfig(wecom.server.URL, "")
	cfg.verifySecret = "shared-secret"
	a, err := newAdapter(cfg)
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	body := marshalPayload(t, samplePayload())
	h := a.handler()

	if rec := doPost(t, h, body, nil); rec.Code != http.StatusUnauthorized {
		t.Errorf("missing signature status = %d, want 401", rec.Code)
	}
	if rec := doPost(t, h, body, map[string]string{"X-NodeHealth-Signature": "sha256=deadbeef"}); rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong signature status = %d, want 401", rec.Code)
	}
	if wecom.count() != 0 {
		t.Errorf("wecom received %d requests before signature verification, want 0", wecom.count())
	}
	rec := doPost(t, h, body, map[string]string{"X-NodeHealth-Signature": syntheticSignature(body, "shared-secret")})
	if rec.Code != http.StatusOK {
		t.Fatalf("valid signature status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if wecom.count() != 1 {
		t.Errorf("wecom received %d requests, want 1", wecom.count())
	}
}

func TestAdapterDeduplicatesAndExpires(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":0,"errmsg":"ok"}`)
	cfg := testAdapterConfig(wecom.server.URL, "")
	a, err := newAdapter(cfg)
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return now }
	h := a.handler()
	body := marshalPayload(t, samplePayload())

	if rec := doPost(t, h, body, nil); rec.Code != http.StatusOK {
		t.Fatalf("first status = %d", rec.Code)
	}
	if rec := doPost(t, h, body, nil); rec.Code != http.StatusOK {
		t.Fatalf("duplicate status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if wecom.count() != 1 {
		t.Fatalf("wecom count = %d, want 1 after duplicate", wecom.count())
	}

	now = now.Add(6 * time.Minute)
	if rec := doPost(t, h, body, nil); rec.Code != http.StatusOK {
		t.Fatalf("after TTL status = %d", rec.Code)
	}
	if wecom.count() != 2 {
		t.Fatalf("wecom count = %d, want 2 after TTL expiry", wecom.count())
	}
}

func TestAdapterRetryOnlyFailedTarget(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":0,"errmsg":"ok"}`)
	feishu := newFakeIMServer(t, `{"code":0,"msg":"success"}`)
	feishu.failNext.Store(1)
	a, err := newAdapter(testAdapterConfig(wecom.server.URL, feishu.server.URL))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	h := a.handler()
	body := marshalPayload(t, samplePayload())

	if rec := doPost(t, h, body, nil); rec.Code != http.StatusBadGateway {
		t.Fatalf("first status = %d, want 502", rec.Code)
	}
	if rec := doPost(t, h, body, nil); rec.Code != http.StatusOK {
		t.Fatalf("retry status = %d, want 200; body = %s", rec.Code, rec.Body.String())
	}
	if wecom.count() != 1 {
		t.Errorf("wecom count = %d, want 1 (no duplicate on retry)", wecom.count())
	}
	if feishu.count() != 1 {
		t.Errorf("feishu successful count = %d, want 1", feishu.count())
	}
}

func TestAdapterRejectsBadRequests(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":0,"errmsg":"ok"}`)
	a, err := newAdapter(testAdapterConfig(wecom.server.URL, ""))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	h := a.handler()

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /events status = %d, want 405", rec.Code)
	}

	if rec := doPost(t, h, []byte("{not-json"), nil); rec.Code != http.StatusBadRequest {
		t.Errorf("invalid JSON status = %d, want 400", rec.Code)
	}
	noEvent := marshalPayload(t, eventPayload{Node: "gn001"})
	if rec := doPost(t, h, noEvent, nil); rec.Code != http.StatusBadRequest {
		t.Errorf("missing event status = %d, want 400", rec.Code)
	}
	if wecom.count() != 0 {
		t.Errorf("wecom received %d requests for bad input, want 0", wecom.count())
	}
}

func TestAdapterHealthEndpoints(t *testing.T) {
	wecom := newFakeIMServer(t, `{"errcode":0,"errmsg":"ok"}`)
	a, err := newAdapter(testAdapterConfig(wecom.server.URL, ""))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	h := a.handler()
	for _, path := range []string{"/healthz", "/readyz"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", path, rec.Code)
		}
	}
}

func TestParseConfig(t *testing.T) {
	dir := t.TempDir()
	wecomFile := filepath.Join(dir, "wecom")
	feishuFile := filepath.Join(dir, "feishu")
	secretFile := filepath.Join(dir, "secret")
	if err := os.WriteFile(wecomFile, []byte("https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(feishuFile, []byte("https://open.feishu.cn/open-apis/bot/v2/hook/token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretFile, []byte("hmac-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := parseConfig([]string{
		"-wecom-webhook-file=" + wecomFile,
		"-feishu-webhook-file=" + feishuFile,
		"-verify-secret-file=" + secretFile,
	}, func(string) string { return "" })
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.wecomURL != "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc" {
		t.Errorf("wecomURL = %q", cfg.wecomURL)
	}
	if cfg.feishuURL != "https://open.feishu.cn/open-apis/bot/v2/hook/token" {
		t.Errorf("feishuURL = %q", cfg.feishuURL)
	}
	if cfg.verifySecret != "hmac-secret" {
		t.Errorf("verifySecret = %q", cfg.verifySecret)
	}

	if _, err := parseConfig(nil, func(string) string { return "" }); err == nil {
		t.Error("expected error when no target configured")
	}
	if _, err := parseConfig([]string{"-wecom-webhook-url=ftp://example.com"}, func(string) string { return "" }); err == nil {
		t.Error("expected error for unsupported URL scheme")
	}
}

func TestParseConfigUsesEnvDefaults(t *testing.T) {
	env := map[string]string{
		"WECOM_WEBHOOK_URL":  "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=env",
		"FEISHU_SIGN_SECRET": "env-secret",
	}
	cfg, err := parseConfig(nil, func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.wecomURL != env["WECOM_WEBHOOK_URL"] {
		t.Errorf("wecomURL = %q", cfg.wecomURL)
	}
	if cfg.feishuSignSecret != "env-secret" {
		t.Errorf("feishuSignSecret = %q", cfg.feishuSignSecret)
	}
}

func TestResolveInlineOrFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret")
	if err := os.WriteFile(path, []byte("  file-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := resolveInlineOrFile("inline-value", path)
	if err != nil {
		t.Fatalf("resolveInlineOrFile: %v", err)
	}
	if got != "file-value" {
		t.Errorf("got %q, want file-value (file overrides inline)", got)
	}
	got, err = resolveInlineOrFile("inline-value", "")
	if err != nil || got != "inline-value" {
		t.Errorf("inline only: got %q, err %v", got, err)
	}
	if _, err := resolveInlineOrFile("", filepath.Join(dir, "missing")); err == nil {
		t.Error("expected error for missing file")
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = resolveInlineOrFile("inline-value", empty)
	if err != nil || got != "" {
		t.Errorf("empty file should disable the value: got %q, err %v", got, err)
	}
}

func TestAdapterDoesNotLeakTargetURLInErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	target := srv.URL + "/open-apis/bot/v2/hook/secret-token-should-not-leak"
	srv.Close()

	a, err := newAdapter(testAdapterConfig("", target))
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	rec := doPost(t, a.handler(), marshalPayload(t, samplePayload()), nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body = %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "secret-token-should-not-leak") {
		t.Errorf("response leaked webhook URL token: %s", rec.Body.String())
	}
}
