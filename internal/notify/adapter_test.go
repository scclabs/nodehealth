/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package notify

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func TestParseFormat(t *testing.T) {
	valid := []struct {
		raw  string
		want Format
	}{
		{"", FormatGeneric},
		{"generic", FormatGeneric},
		{"GENERIC", FormatGeneric},
		{"feishu", FormatFeishu},
		{" Feishu ", FormatFeishu},
		{"dingtalk", FormatDingTalk},
		{"wecom", FormatWeCom},
		{"slack", FormatSlack},
	}
	for _, tc := range valid {
		got, err := ParseFormat(tc.raw)
		if err != nil {
			t.Fatalf("ParseFormat(%q) unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("ParseFormat(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	if _, err := ParseFormat("unknown-im"); err == nil {
		t.Fatal("expected ParseFormat to reject unsupported format")
	}
}

func TestFeishuAdapterSigningColorsAndResponseCodeInspection(t *testing.T) {
	const signSecret = "feishu-bot-sign-secret"
	secretPath := filepath.Join(t.TempDir(), "feishu-secret")
	if err := os.WriteFile(secretPath, []byte(signSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var attempts atomic.Int32
	gotBodies := make(chan []byte, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		switch n {
		case 1:
			// Simulate Feishu HTTP 200 rate-limit error (retryable).
			_, _ = w.Write([]byte(`{"code":9499,"msg":"too many requests"}`))
		case 2:
			gotBodies <- body
			_, _ = w.Write([]byte(`{"code":0,"msg":"success"}`))
		default:
			// Simulate Feishu HTTP 200 signature mismatch (non-retryable).
			_, _ = w.Write([]byte(`{"code":19021,"msg":"sign match fail"}`))
		}
	}))
	defer srv.Close()

	fixedNow := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	sentCh := make(chan string, 4)

	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL + "/open-apis/bot/v2/hook/secret-token-123",
		Format:          FormatFeishu,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		SecretFile:      secretPath,
		ClusterName:     "bz1-dev2",
		InitialBackoff:  5 * time.Millisecond,
		MaxAttempts:     3,
		Now:             func() time.Time { return fixedNow },
		OnSent:          func(ev, res string) { sentCh <- ev + ":" + res },
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- notifier.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start error: %v", err)
		}
	}()

	notifier.Notify(EventPayload{
		Event:   EventNodeQuarantined,
		Node:    "gn-192-168-101-94",
		Policy:  "rtx4090-pool",
		Layer:   "L1",
		Reason:  "GPUXidError",
		Metrics: []nhv1alpha1.DiagnosticMetric{{Name: "dcgm_diag_pass", Value: "0"}},
		Message: "Fatal Xid 79 detected",
	})

	var raw []byte
	select {
	case raw = <-gotBodies:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for retried Feishu webhook")
	}

	select {
	case res := <-sentCh:
		if res != EventNodeQuarantined+":"+ResultSucceeded {
			t.Fatalf("first OnSent = %q, want succeeded after rate-limit retry", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first OnSent")
	}

	var decoded feishuRequest
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal feishu card: %v", err)
	}
	if decoded.MsgType != "interactive" || decoded.Card.Header.Template != "red" {
		t.Fatalf("unexpected feishu card header: %+v", decoded)
	}
	wantTS := "1798110000"
	if decoded.Timestamp != wantTS {
		t.Fatalf("feishu timestamp = %q, want %q", decoded.Timestamp, wantTS)
	}
	mac := hmac.New(sha256.New, []byte(wantTS+"\n"+signSecret))
	wantSign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if decoded.Sign != wantSign {
		t.Fatalf("feishu sign = %q, want %q", decoded.Sign, wantSign)
	}
	if len(decoded.Card.Elements) != 1 || !strings.Contains(decoded.Card.Elements[0].Content, "gn-192-168-101-94") {
		t.Fatalf("unexpected feishu card content: %+v", decoded.Card.Elements)
	}

	// Second event hits non-retryable code 19021 -> must fail without extra retries (attempt count goes from 2 to 3).
	notifier.Notify(EventPayload{
		Event: EventNodeRecovered,
		Node:  "gn-192-168-101-94",
	})
	select {
	case res := <-sentCh:
		if res != EventNodeRecovered+":"+ResultFailed {
			t.Fatalf("second OnSent = %q, want failed on Feishu code 19021", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for second OnSent")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3 (no retry on non-retryable code 19021)", got)
	}
}

func TestDingTalkWeComAndSlackAdapters(t *testing.T) {
	fixedNow := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)

	t.Run("dingtalk query signature and errcode check", func(t *testing.T) {
		adp, err := NewAdapter(FormatDingTalk)
		if err != nil {
			t.Fatal(err)
		}
		secret := []byte("SEC-dingtalk-key")
		prep, err := adp.BuildRequest(
			"https://oapi.dingtalk.com/robot/send?access_token=tok123",
			EventPayload{Event: EventNodeSuspected, Node: "adapter-gpu-01", Reason: "SlowNode", Timestamp: fixedNow},
			secret,
			fixedNow,
		)
		if err != nil {
			t.Fatalf("BuildRequest: %v", err)
		}
		if !strings.Contains(prep.URL, "access_token=tok123") ||
			!strings.Contains(prep.URL, "timestamp=1798110000000") ||
			!strings.Contains(prep.URL, "sign=") {
			t.Fatalf("expected signed dingtalk query URL, got %q", prep.URL)
		}
		if retryable, err := adp.CheckResponse(http.StatusOK, []byte(`{"errcode":0,"errmsg":"ok"}`)); err != nil || retryable {
			t.Fatalf("expected errcode=0 ok, got retryable=%v err=%v", retryable, err)
		}
		if retryable, err := adp.CheckResponse(http.StatusOK, []byte(`{"errcode":130101,"errmsg":"send too fast"}`)); err == nil || !retryable {
			t.Fatalf("expected errcode=130101 retryable error, got retryable=%v err=%v", retryable, err)
		}
		if retryable, err := adp.CheckResponse(http.StatusOK, []byte(`{"errcode":310000,"errmsg":"sign not match"}`)); err == nil || retryable {
			t.Fatalf("expected errcode=310000 non-retryable error, got retryable=%v err=%v", retryable, err)
		}
	})

	t.Run("wecom UTF-8 byte ceiling and errcode check", func(t *testing.T) {
		adp, err := NewAdapter(FormatWeCom)
		if err != nil {
			t.Fatal(err)
		}
		longCJK := strings.Repeat("GPU节点异常诊断压测超时请检查硬件状态", 120)
		prep, err := adp.BuildRequest(
			"https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=k1",
			EventPayload{Event: EventDiagnosticFailed, Node: "gpu-02", Message: longCJK, Timestamp: fixedNow},
			nil,
			fixedNow,
		)
		if err != nil {
			t.Fatalf("BuildRequest: %v", err)
		}
		var req wecomRequest
		if err := json.Unmarshal(prep.Body, &req); err != nil {
			t.Fatalf("unmarshal wecom request: %v", err)
		}
		if len(req.Markdown.Content) > 4096 {
			t.Fatalf("wecom markdown content length %d exceeds 4096-byte API limit", len(req.Markdown.Content))
		}
		if !utf8.ValidString(req.Markdown.Content) {
			t.Fatal("wecom truncated markdown broke UTF-8 validity")
		}
		if retryable, err := adp.CheckResponse(http.StatusOK, []byte(`{"errcode":45009,"errmsg":"api freq out of limit"}`)); err == nil || !retryable {
			t.Fatalf("expected wecom 45009 retryable error, got retryable=%v err=%v", retryable, err)
		}
	})

	t.Run("slack attachment colors and signature", func(t *testing.T) {
		adp, err := NewAdapter(FormatSlack)
		if err != nil {
			t.Fatal(err)
		}
		prep, err := adp.BuildRequest(
			"https://hooks.slack.com/services/T00/B00/XXX",
			EventPayload{Event: EventNodeRecovered, Node: "gpu-03", Version: DefaultPayloadVersion, Timestamp: fixedNow},
			[]byte("slack-signing"),
			fixedNow,
		)
		if err != nil {
			t.Fatalf("BuildRequest: %v", err)
		}
		if prep.Headers[SignatureHeader] == "" {
			t.Fatal("expected X-NodeHealth-Signature header when secret is provided")
		}
		var req slackRequest
		if err := json.Unmarshal(prep.Body, &req); err != nil {
			t.Fatalf("unmarshal slack request: %v", err)
		}
		if len(req.Attachments) != 1 || req.Attachments[0].Color != "#2eb886" {
			t.Fatalf("expected green recovery attachment, got %+v", req.Attachments)
		}
	})
}

func TestWebhookURLFileHotReloadAndPathSanitization(t *testing.T) {
	// Verify IM path token redaction in SanitizeURLForLog.
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{
			raw:  "https://open.feishu.cn/open-apis/bot/v2/hook/abcdef-123456?foo=1",
			want: "https://open.feishu.cn/open-apis/bot/v2/hook/REDACTED",
		},
		{
			raw:  "https://hooks.slack.com/services/T111/B222/SecretTokenXYZ",
			want: "https://hooks.slack.com/services/REDACTED",
		},
		{
			raw:  "https://discord.com/api/webhooks/12345/secretToken",
			want: "https://discord.com/api/webhooks/REDACTED",
		},
	} {
		if got := SanitizeURLForLog(tc.raw); got != tc.want {
			t.Fatalf("SanitizeURLForLog(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	// Mutual exclusivity between URL and URLFile.
	dir := t.TempDir()
	urlFile := filepath.Join(dir, "url")
	if err := os.WriteFile(urlFile, []byte(testWebhookURL+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWebhookNotifier(WebhookConfig{
		URL:     testWebhookURL,
		URLFile: urlFile,
	}); err == nil {
		t.Fatal("expected error when both URL and URLFile are set")
	}

	// Hot-reload URLFile from server A to server B, and reject invalid SSRF rotation.
	srvACh := make(chan string, 2)
	srvBCh := make(chan string, 2)
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		srvACh <- "A"
		w.WriteHeader(http.StatusOK)
	}))
	defer srvA.Close()
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		srvBCh <- "B"
		w.WriteHeader(http.StatusOK)
	}))
	defer srvB.Close()

	if err := os.WriteFile(urlFile, []byte(srvA.URL+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	n, err := NewWebhookNotifier(WebhookConfig{
		URLFile:         urlFile,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier with URLFile: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start error: %v", err)
		}
	}()

	n.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n1"})
	select {
	case <-srvACh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for srvA delivery")
	}

	// Rotate URLFile to srvB.
	if err := os.WriteFile(urlFile, []byte(srvB.URL+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t1 := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(urlFile, t1, t1); err != nil {
		t.Fatal(err)
	}

	n.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n2"})
	select {
	case <-srvBCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for rotated srvB delivery")
	}

	// Rotate URLFile to a blocked metadata IP -> rejected, keeps delivering to srvB.
	if err := os.WriteFile(urlFile, []byte("http://169.254.169.254/latest/meta-data\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t2 := t1.Add(2 * time.Second)
	if err := os.Chtimes(urlFile, t2, t2); err != nil {
		t.Fatal(err)
	}

	n.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n3"})
	select {
	case <-srvBCh:
	case <-time.After(3 * time.Second):
		t.Fatal("expected fallback delivery to srvB after invalid rotated URLFile")
	}
}
