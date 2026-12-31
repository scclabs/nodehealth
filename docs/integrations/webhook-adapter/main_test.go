package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func init() {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func samplePayload() eventPayload {
	return eventPayload{
		Version:   "1",
		Event:     "NodeQuarantined",
		Timestamp: time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC),
		Cluster:   "prod-gpu-cluster",
		Policy:    "gpu-pool",
		Node:      "gn001",
		Layer:     "L1",
		Reason:    "GPUXidError=True",
		Report:    "node-report-gn001",
		Metric:    &diagnosticMetric{Name: "sm_clock_mhz", Value: "1980", Unit: "MHz"},
		Message:   "Node quarantined with taint scclabs.dev/node-unhealthy",
	}
}

func marshalPayload(t *testing.T, p eventPayload) []byte {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return raw
}

func syntheticSignature(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestSeverityOf(t *testing.T) {
	tests := []struct {
		event string
		want  severity
	}{
		{"NodeQuarantined", severityCritical},
		{"QuarantineBlockedByBudget", severityCritical},
		{"DomainFaultDetected", severityCritical},
		{"NodeRepairRequired", severityCritical},
		{"DiagnosticFailed", severityCritical},
		{"NodeDrainTimeout", severityCritical},
		{"StandbyUnavailable", severityCritical},
		{"DiagnosticInconclusive", severityWarning},
		{"NodeFlappingDetected", severityWarning},
		{"NodeSuspected", severityWarning},
		{"NodeDrainPending", severityWarning},
		{"NodeDrained", severityProgress},
		{"NodeRemediationRequested", severityProgress},
		{"NodeRecovered", severityRecovery},
		{"SomeUnknownEvent", severityCritical},
	}
	for _, tc := range tests {
		if got := severityOf(tc.event); got != tc.want {
			t.Errorf("severityOf(%q) = %q, want %q", tc.event, got, tc.want)
		}
	}
}

func TestBuildWeComMessage(t *testing.T) {
	raw, err := buildWeComBody(samplePayload())
	if err != nil {
		t.Fatalf("buildWeComBody: %v", err)
	}
	var body struct {
		MsgType  string `json:"msgtype"`
		Markdown struct {
			Content string `json:"content"`
		} `json:"markdown"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal wecom body: %v", err)
	}
	if body.MsgType != "markdown" {
		t.Errorf("msgtype = %q, want markdown", body.MsgType)
	}
	for _, want := range []string{
		"【严重】", "NodeHealth", "NodeQuarantined", "prod-gpu-cluster", "gn001",
		"gpu-pool", "L1", "GPUXidError=True", "node-report-gn001", "sm_clock_mhz=1980 MHz",
	} {
		if !strings.Contains(body.Markdown.Content, want) {
			t.Errorf("wecom markdown missing %q:\n%s", want, body.Markdown.Content)
		}
	}
}

func TestBuildWeComMessageTruncatesToLimit(t *testing.T) {
	p := samplePayload()
	p.Message = strings.Repeat("故障", 4000)
	raw, err := buildWeComBody(p)
	if err != nil {
		t.Fatalf("buildWeComBody: %v", err)
	}
	var body struct {
		Markdown struct {
			Content string `json:"content"`
		} `json:"markdown"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(body.Markdown.Content) > wecomMaxContentBytes {
		t.Errorf("content length = %d, want <= %d", len(body.Markdown.Content), wecomMaxContentBytes)
	}
	if !utf8.ValidString(body.Markdown.Content) {
		t.Error("truncated content is not valid UTF-8")
	}
}

func TestFeishuSignVector(t *testing.T) {
	got := feishuSign("1700000000", "test-secret")
	const want = "mbm4Y4oluIPQ00qlBIhX8vAZ0EKv3nw0LuTb91jPL84="
	if got != want {
		t.Errorf("feishuSign = %q, want %q", got, want)
	}
}

func TestBuildFeishuMessage(t *testing.T) {
	ts := time.Unix(1700000000, 0)
	raw, err := buildFeishuBody(samplePayload(), "test-secret", ts)
	if err != nil {
		t.Fatalf("buildFeishuBody: %v", err)
	}
	var body struct {
		Timestamp string `json:"timestamp"`
		Sign      string `json:"sign"`
		MsgType   string `json:"msg_type"`
		Card      struct {
			Header struct {
				Template string `json:"template"`
				Title    struct {
					Content string `json:"content"`
				} `json:"title"`
			} `json:"header"`
			Elements []struct {
				Content string `json:"content"`
			} `json:"elements"`
		} `json:"card"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal feishu body: %v", err)
	}
	if body.MsgType != "interactive" {
		t.Errorf("msg_type = %q, want interactive", body.MsgType)
	}
	if body.Timestamp != "1700000000" {
		t.Errorf("timestamp = %q, want 1700000000", body.Timestamp)
	}
	if body.Sign != "mbm4Y4oluIPQ00qlBIhX8vAZ0EKv3nw0LuTb91jPL84=" {
		t.Errorf("sign = %q", body.Sign)
	}
	if body.Card.Header.Template != "red" {
		t.Errorf("header template = %q, want red", body.Card.Header.Template)
	}
	if !strings.Contains(body.Card.Header.Title.Content, "NodeQuarantined") {
		t.Errorf("title = %q, want event name", body.Card.Header.Title.Content)
	}
	if len(body.Card.Elements) == 0 || !strings.Contains(body.Card.Elements[0].Content, "gn001") {
		t.Errorf("elements = %+v, want node details", body.Card.Elements)
	}
}

func TestBuildFeishuMessageWithoutSecret(t *testing.T) {
	raw, err := buildFeishuBody(samplePayload(), "", time.Unix(1700000000, 0))
	if err != nil {
		t.Fatalf("buildFeishuBody: %v", err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, ok := body["sign"]; ok {
		t.Error("sign should be omitted when secret is empty")
	}
	if _, ok := body["timestamp"]; ok {
		t.Error("timestamp should be omitted when secret is empty")
	}
}

func TestBuildFeishuMessageInfoTemplate(t *testing.T) {
	p := samplePayload()
	p.Event = "NodeRecovered"
	raw, err := buildFeishuBody(p, "", time.Unix(1700000000, 0))
	if err != nil {
		t.Fatalf("buildFeishuBody: %v", err)
	}
	var body struct {
		Card struct {
			Header struct {
				Template string `json:"template"`
			} `json:"header"`
		} `json:"card"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Card.Header.Template != "green" {
		t.Errorf("template = %q, want green", body.Card.Header.Template)
	}
}

func TestSeverityRenderingMatchesControllerAdapters(t *testing.T) {
	tests := []struct {
		event       string
		label       string
		feishuColor string
		wecomColor  string
	}{
		{"NodeQuarantined", "【严重】", "red", "warning"},
		{"NodeSuspected", "【警告】", "orange", "warning"},
		{"NodeDrained", "【处理中】", "blue", "comment"},
		{"NodeRemediationRequested", "【处理中】", "blue", "comment"},
		{"NodeRecovered", "【通知】", "green", "info"},
	}
	for _, tc := range tests {
		sev := severityOf(tc.event)
		if got := sev.label(); got != tc.label {
			t.Errorf("severityOf(%q).label() = %q, want %q", tc.event, got, tc.label)
		}
		if got := sev.feishuTemplate(); got != tc.feishuColor {
			t.Errorf("severityOf(%q).feishuTemplate() = %q, want %q", tc.event, got, tc.feishuColor)
		}
		if got := sev.wecomColor(); got != tc.wecomColor {
			t.Errorf("severityOf(%q).wecomColor() = %q, want %q", tc.event, got, tc.wecomColor)
		}
	}
}
