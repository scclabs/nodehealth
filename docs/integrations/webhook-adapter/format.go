package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	wecomMaxContentBytes  = 4096
	feishuMaxContentBytes = 8000
)

// diagnosticMetric mirrors nodehealth's EventPayload metric entry.
type diagnosticMetric struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Unit  string `json:"unit,omitempty"`
}

// eventPayload mirrors nodehealth's notify.EventPayload JSON schema.
type eventPayload struct {
	Version   string             `json:"version"`
	Event     string             `json:"event"`
	Timestamp time.Time          `json:"timestamp"`
	Cluster   string             `json:"cluster,omitempty"`
	Policy    string             `json:"policy,omitempty"`
	Node      string             `json:"node"`
	Layer     string             `json:"layer,omitempty"`
	Reason    string             `json:"reason,omitempty"`
	Report    string             `json:"report,omitempty"`
	Metric    *diagnosticMetric  `json:"metric,omitempty"`
	Metrics   []diagnosticMetric `json:"metrics,omitempty"`
	Message   string             `json:"message,omitempty"`
}

type severity string

const (
	severityCritical severity = "critical"
	severityWarning  severity = "warning"
	severityProgress severity = "progress"
	severityRecovery severity = "info"
)

// severityOf maps nodehealth lifecycle events to alert severity, mirroring the
// controller's built-in adapters (internal/notify/adapter.go classifyEventSeverity).
func severityOf(event string) severity {
	switch event {
	case "NodeRecovered":
		return severityRecovery
	case "NodeSuspected", "DiagnosticInconclusive", "NodeDrainPending", "NodeFlappingDetected":
		return severityWarning
	case "NodeDrained", "NodeRemediationRequested":
		return severityProgress
	default:
		return severityCritical
	}
}

func (s severity) label() string {
	switch s {
	case severityCritical:
		return "【严重】"
	case severityProgress:
		return "【处理中】"
	case severityRecovery:
		return "【通知】"
	default:
		return "【警告】"
	}
}

func (s severity) feishuTemplate() string {
	switch s {
	case severityCritical:
		return "red"
	case severityProgress:
		return "blue"
	case severityRecovery:
		return "green"
	default:
		return "orange"
	}
}

func (s severity) wecomColor() string {
	switch s {
	case severityProgress:
		return "comment"
	case severityRecovery:
		return "info"
	default:
		return "warning"
	}
}

func alertFields(p eventPayload) []string {
	fields := make([]string, 0, 9)
	add := func(label, value string) {
		if value == "" {
			return
		}
		fields = append(fields, fmt.Sprintf("**%s**：%s", label, value))
	}
	add("集群", p.Cluster)
	add("节点", p.Node)
	add("策略", p.Policy)
	add("层级", p.Layer)
	add("原因", p.Reason)
	add("报告", p.Report)
	if metrics := formatMetrics(p); metrics != "" {
		add("指标", metrics)
	}
	add("消息", p.Message)
	if !p.Timestamp.IsZero() {
		add("时间", p.Timestamp.UTC().Format("2006-01-02 15:04:05 UTC"))
	}
	return fields
}

func formatMetrics(p eventPayload) string {
	metrics := p.Metrics
	if len(metrics) == 0 && p.Metric != nil {
		metrics = []diagnosticMetric{*p.Metric}
	}
	if len(metrics) == 0 {
		return ""
	}
	parts := make([]string, 0, len(metrics))
	for _, m := range metrics {
		entry := m.Name + "=" + m.Value
		if m.Unit != "" {
			entry += " " + m.Unit
		}
		parts = append(parts, entry)
	}
	return strings.Join(parts, "；")
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := s[:maxBytes]
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut
}

type wecomMarkdown struct {
	Content string `json:"content"`
}

type wecomBody struct {
	MsgType  string        `json:"msgtype"`
	Markdown wecomMarkdown `json:"markdown"`
}

func buildWeComBody(p eventPayload) ([]byte, error) {
	sev := severityOf(p.Event)
	lines := []string{
		fmt.Sprintf(`### <font color="%s">%s NodeHealth 告警 · %s</font>`, sev.wecomColor(), sev.label(), p.Event),
		"",
	}
	for _, field := range alertFields(p) {
		lines = append(lines, "> "+field)
	}
	content := truncateUTF8(strings.Join(lines, "\n"), wecomMaxContentBytes)
	return json.Marshal(wecomBody{
		MsgType:  "markdown",
		Markdown: wecomMarkdown{Content: content},
	})
}

type feishuCardConfig struct {
	WideScreenMode bool `json:"wide_screen_mode"`
}

type feishuCardTitle struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

type feishuCardHeader struct {
	Template string          `json:"template"`
	Title    feishuCardTitle `json:"title"`
}

type feishuCardElement struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

type feishuCard struct {
	Config   feishuCardConfig    `json:"config"`
	Header   feishuCardHeader    `json:"header"`
	Elements []feishuCardElement `json:"elements"`
}

type feishuBody struct {
	Timestamp string     `json:"timestamp,omitempty"`
	Sign      string     `json:"sign,omitempty"`
	MsgType   string     `json:"msg_type"`
	Card      feishuCard `json:"card"`
}

// feishuSign implements Feishu custom bot signature: base64(HMAC-SHA256(key=timestamp+"\n"+secret, data="")).
func feishuSign(timestamp, secret string) string {
	mac := hmac.New(sha256.New, []byte(timestamp+"\n"+secret))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func buildFeishuBody(p eventPayload, secret string, now time.Time) ([]byte, error) {
	sev := severityOf(p.Event)
	content := truncateUTF8(strings.Join(alertFields(p), "\n"), feishuMaxContentBytes)
	body := feishuBody{
		MsgType: "interactive",
		Card: feishuCard{
			Config: feishuCardConfig{WideScreenMode: true},
			Header: feishuCardHeader{
				Template: sev.feishuTemplate(),
				Title: feishuCardTitle{
					Tag:     "plain_text",
					Content: fmt.Sprintf("%s NodeHealth 告警 · %s", sev.label(), p.Event),
				},
			},
			Elements: []feishuCardElement{{Tag: "markdown", Content: content}},
		},
	}
	if secret != "" {
		timestamp := strconv.FormatInt(now.Unix(), 10)
		body.Timestamp = timestamp
		body.Sign = feishuSign(timestamp, secret)
	}
	return json.Marshal(body)
}
