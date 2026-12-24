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
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

// Format identifies the outbound webhook payload wire format.
type Format string

const (
	// FormatGeneric delivers the native NodeHealth EventPayload JSON (default).
	FormatGeneric Format = "generic"
	// FormatFeishu delivers Feishu / Lark Custom Bot v2 interactive cards.
	FormatFeishu Format = "feishu"
	// FormatDingTalk delivers DingTalk Custom Robot Markdown messages.
	FormatDingTalk Format = "dingtalk"
	// FormatWeCom delivers WeCom (Enterprise WeChat) Group Robot Markdown messages.
	FormatWeCom Format = "wecom"
	// FormatSlack delivers Slack / Mattermost Incoming Webhook attachment payloads.
	FormatSlack Format = "slack"

	maxCardMessageBytes  = 2400
	maxWeComContentBytes = 3900
	msgTypeMarkdown      = "markdown"
)

// ValidFormats returns all supported webhook wire formats in canonical order.
func ValidFormats() []string {
	return []string{
		string(FormatGeneric),
		string(FormatFeishu),
		string(FormatDingTalk),
		string(FormatWeCom),
		string(FormatSlack),
	}
}

// ParseFormat normalizes and validates a webhook format identifier.
// An empty string defaults to FormatGeneric.
func ParseFormat(raw string) (Format, error) {
	switch Format(strings.ToLower(strings.TrimSpace(raw))) {
	case "", FormatGeneric:
		return FormatGeneric, nil
	case FormatFeishu:
		return FormatFeishu, nil
	case FormatDingTalk:
		return FormatDingTalk, nil
	case FormatWeCom:
		return FormatWeCom, nil
	case FormatSlack:
		return FormatSlack, nil
	default:
		return "", fmt.Errorf("unsupported webhook format %q (supported: %s)",
			raw, strings.Join(ValidFormats(), ", "))
	}
}

// PreparedRequest holds the adapter-rendered target URL, body, and format-specific headers.
type PreparedRequest struct {
	URL     string
	Body    []byte
	Headers map[string]string
}

// Adapter encodes an EventPayload for a target webhook receiver and validates its HTTP response.
type Adapter interface {
	Format() Format
	BuildRequest(endpoint string, payload EventPayload, secret []byte, now time.Time) (PreparedRequest, error)
	CheckResponse(statusCode int, respBody []byte) (retryable bool, err error)
}

// NewAdapter constructs the Adapter implementation for format.
func NewAdapter(format Format) (Adapter, error) {
	normalized, err := ParseFormat(string(format))
	if err != nil {
		return nil, err
	}
	switch normalized {
	case FormatGeneric:
		return genericAdapter{}, nil
	case FormatFeishu:
		return feishuAdapter{}, nil
	case FormatDingTalk:
		return dingtalkAdapter{}, nil
	case FormatWeCom:
		return wecomAdapter{}, nil
	case FormatSlack:
		return slackAdapter{}, nil
	default:
		return nil, fmt.Errorf("unsupported webhook format %q", normalized)
	}
}

type eventSeverity int

const (
	severityCritical eventSeverity = iota
	severityWarning
	severityProgress
	severityRecovery
)

func classifyEventSeverity(event string) eventSeverity {
	switch event {
	case EventNodeRecovered:
		return severityRecovery
	case EventNodeSuspected, EventDiagnosticInconclusive, EventNodeDrainPending, EventNodeFlappingDetected:
		return severityWarning
	case EventNodeDrained, EventNodeRemediationRequested:
		return severityProgress
	default:
		return severityCritical
	}
}

func checkHTTPStatus(statusCode int) (retryable bool, err error) {
	switch {
	case statusCode >= http.StatusOK && statusCode < http.StatusMultipleChoices:
		return false, nil
	case statusCode >= http.StatusMultipleChoices && statusCode < http.StatusBadRequest:
		return false, fmt.Errorf("webhook redirect rejected with status %d", statusCode)
	case statusCode == http.StatusTooManyRequests || statusCode == http.StatusRequestTimeout:
		return true, fmt.Errorf("webhook returned retryable status %d", statusCode)
	case statusCode >= http.StatusInternalServerError:
		return true, fmt.Errorf("webhook returned server error status %d", statusCode)
	default:
		return false, fmt.Errorf("webhook returned client error status %d", statusCode)
	}
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	const ellipsis = "..."
	if maxBytes <= len(ellipsis) {
		return ellipsis[:maxBytes]
	}
	limit := maxBytes - len(ellipsis)
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + ellipsis
}

func formatMetricsSummary(payload EventPayload) string {
	metrics := payload.Metrics
	if len(metrics) == 0 && payload.Metric != nil {
		metrics = []nhv1alpha1.DiagnosticMetric{*payload.Metric}
	}
	if len(metrics) == 0 {
		return ""
	}
	parts := make([]string, 0, len(metrics))
	for _, m := range metrics {
		if m.Unit != "" {
			parts = append(parts, fmt.Sprintf("%s=%s %s", m.Name, m.Value, m.Unit))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%s", m.Name, m.Value))
		}
	}
	return truncateUTF8Bytes(strings.Join(parts, ", "), 512)
}

func dashOrValue(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func buildMarkdownBulletLines(payload EventPayload, maxMsgBytes int) []string {
	lines := make([]string, 0, 8)
	if payload.Cluster != "" {
		lines = append(lines, fmt.Sprintf("- **Cluster**: `%s`", payload.Cluster))
	}
	lines = append(lines, fmt.Sprintf("- **Node**: `%s`", dashOrValue(payload.Node)))
	if payload.Policy != "" || payload.Layer != "" {
		lines = append(lines, fmt.Sprintf("- **Layer / Policy**: `%s` / `%s`",
			dashOrValue(payload.Layer), dashOrValue(payload.Policy)))
	}
	if payload.Reason != "" {
		lines = append(lines, fmt.Sprintf("- **Reason**: `%s`", payload.Reason))
	}
	if payload.Report != "" {
		lines = append(lines, fmt.Sprintf("- **Report**: `%s`", payload.Report))
	}
	if m := formatMetricsSummary(payload); m != "" {
		lines = append(lines, fmt.Sprintf("- **Metrics**: `%s`", m))
	}
	if msg := strings.TrimSpace(payload.Message); msg != "" {
		lines = append(lines, fmt.Sprintf("- **Detail**: %s", truncateUTF8Bytes(msg, maxMsgBytes)))
	}
	if !payload.Timestamp.IsZero() {
		lines = append(lines, fmt.Sprintf("- **Time**: `%s`", payload.Timestamp.UTC().Format(time.RFC3339)))
	}
	return lines
}

// genericAdapter preserves the native NodeHealth EventPayload JSON contract.
type genericAdapter struct{}

func (genericAdapter) Format() Format { return FormatGeneric }

func (genericAdapter) BuildRequest(
	endpoint string,
	payload EventPayload,
	secret []byte,
	_ time.Time,
) (PreparedRequest, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return PreparedRequest{}, err
	}
	var headers map[string]string
	if len(secret) > 0 {
		headers = map[string]string{
			SignatureHeader: ComputeSignature(body, secret),
		}
	}
	return PreparedRequest{
		URL:     endpoint,
		Body:    body,
		Headers: headers,
	}, nil
}

func (genericAdapter) CheckResponse(statusCode int, _ []byte) (bool, error) {
	return checkHTTPStatus(statusCode)
}

// feishuAdapter renders Feishu / Lark Custom Bot v2 interactive cards and verifies JSON response codes.
type feishuAdapter struct{}

type feishuRequest struct {
	Timestamp string     `json:"timestamp,omitempty"`
	Sign      string     `json:"sign,omitempty"`
	MsgType   string     `json:"msg_type"`
	Card      feishuCard `json:"card"`
}

type feishuCard struct {
	Header   feishuCardHeader    `json:"header"`
	Elements []feishuCardElement `json:"elements"`
}

type feishuCardHeader struct {
	Template string          `json:"template"`
	Title    feishuPlainText `json:"title"`
}

type feishuPlainText struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

type feishuCardElement struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

type feishuResponse struct {
	Code          *int   `json:"code"`
	Msg           string `json:"msg"`
	StatusCode    *int   `json:"StatusCode"`
	StatusMessage string `json:"StatusMessage"`
}

func (feishuAdapter) Format() Format { return FormatFeishu }

// ComputeFeishuSign computes the Feishu Custom Bot v2 base64 HMAC-SHA256 signature.
// Feishu uses "<unix_seconds>\n<secret>" as the HMAC key over an empty message.
func ComputeFeishuSign(timestamp string, secret []byte) string {
	key := make([]byte, 0, len(timestamp)+1+len(secret))
	key = append(key, timestamp...)
	key = append(key, '\n')
	key = append(key, secret...)
	mac := hmac.New(sha256.New, key)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func feishuHeaderTemplate(sev eventSeverity) string {
	switch sev {
	case severityRecovery:
		return "green"
	case severityWarning:
		return "orange"
	case severityProgress:
		return "blue"
	default:
		return "red"
	}
}

func (feishuAdapter) BuildRequest(
	endpoint string,
	payload EventPayload,
	secret []byte,
	now time.Time,
) (PreparedRequest, error) {
	title := fmt.Sprintf("[NodeHealth] %s", payload.Event)
	if payload.Node != "" {
		title = fmt.Sprintf("[NodeHealth] %s — %s", payload.Event, payload.Node)
	}
	req := feishuRequest{
		MsgType: "interactive",
		Card: feishuCard{
			Header: feishuCardHeader{
				Template: feishuHeaderTemplate(classifyEventSeverity(payload.Event)),
				Title: feishuPlainText{
					Tag:     "plain_text",
					Content: title,
				},
			},
			Elements: []feishuCardElement{
				{
					Tag:     msgTypeMarkdown,
					Content: strings.Join(buildMarkdownBulletLines(payload, maxCardMessageBytes), "\n"),
				},
			},
		},
	}
	if len(secret) > 0 {
		ts := strconv.FormatInt(now.Unix(), 10)
		req.Timestamp = ts
		req.Sign = ComputeFeishuSign(ts, secret)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return PreparedRequest{}, err
	}
	return PreparedRequest{
		URL:  endpoint,
		Body: body,
	}, nil
}

func (feishuAdapter) CheckResponse(statusCode int, respBody []byte) (bool, error) {
	if retryable, err := checkHTTPStatus(statusCode); err != nil {
		return retryable, err
	}
	trimmed := bytes.TrimSpace(respBody)
	if len(trimmed) == 0 {
		return false, nil
	}
	var resp feishuResponse
	if err := json.Unmarshal(trimmed, &resp); err != nil {
		return false, fmt.Errorf("parse feishu webhook response: %w", err)
	}
	var code int
	var msg string
	switch {
	case resp.Code != nil:
		code = *resp.Code
		msg = resp.Msg
	case resp.StatusCode != nil:
		code = *resp.StatusCode
		msg = resp.StatusMessage
	default:
		return false, nil
	}
	if code == 0 {
		return false, nil
	}
	retryable := code == 9499 || code == 11232 || code == 11233 || code == 99991400
	return retryable, fmt.Errorf("feishu webhook returned error code %d: %s", code, msg)
}

// dingtalkAdapter renders DingTalk Custom Robot Markdown messages with optional query-string HMAC signing.
type dingtalkAdapter struct{}

type dingtalkRequest struct {
	MsgType  string           `json:"msgtype"`
	Markdown dingtalkMarkdown `json:"markdown"`
}

type dingtalkMarkdown struct {
	Title string `json:"title"`
	Text  string `json:"text"`
}

type errCodeResponse struct {
	ErrCode *int   `json:"errcode"`
	ErrMsg  string `json:"errmsg"`
}

func (dingtalkAdapter) Format() Format { return FormatDingTalk }

// ComputeDingTalkSign computes the DingTalk Custom Robot base64 HMAC-SHA256 signature.
// DingTalk uses secret as the HMAC key over the message "<unix_millis>\n<secret>".
func ComputeDingTalkSign(timestampMillis string, secret []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(timestampMillis))
	_, _ = mac.Write([]byte{'\n'})
	_, _ = mac.Write(secret)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func (dingtalkAdapter) BuildRequest(
	endpoint string,
	payload EventPayload,
	secret []byte,
	now time.Time,
) (PreparedRequest, error) {
	targetURL := endpoint
	if len(secret) > 0 {
		parsed, err := url.Parse(endpoint)
		if err != nil {
			return PreparedRequest{}, fmt.Errorf("parse dingtalk webhook URL: %w", err)
		}
		tsMillis := strconv.FormatInt(now.UnixMilli(), 10)
		q := parsed.Query()
		q.Set("timestamp", tsMillis)
		q.Set("sign", ComputeDingTalkSign(tsMillis, secret))
		parsed.RawQuery = q.Encode()
		targetURL = parsed.String()
	}

	title := fmt.Sprintf("[NodeHealth] %s", payload.Event)
	if payload.Node != "" {
		title = fmt.Sprintf("[NodeHealth] %s (%s)", payload.Event, payload.Node)
	}
	heading := fmt.Sprintf("### %s\n", title)
	text := heading + strings.Join(buildMarkdownBulletLines(payload, maxCardMessageBytes), "\n")
	body, err := json.Marshal(dingtalkRequest{
		MsgType: msgTypeMarkdown,
		Markdown: dingtalkMarkdown{
			Title: title,
			Text:  text,
		},
	})
	if err != nil {
		return PreparedRequest{}, err
	}
	return PreparedRequest{
		URL:  targetURL,
		Body: body,
	}, nil
}

func (dingtalkAdapter) CheckResponse(statusCode int, respBody []byte) (bool, error) {
	if retryable, err := checkHTTPStatus(statusCode); err != nil {
		return retryable, err
	}
	return checkErrCodeResponse("dingtalk", respBody, 130101, -1)
}

// wecomAdapter renders WeCom (Enterprise WeChat) Group Robot Markdown messages within the 4096-byte limit.
type wecomAdapter struct{}

type wecomRequest struct {
	MsgType  string        `json:"msgtype"`
	Markdown wecomMarkdown `json:"markdown"`
}

type wecomMarkdown struct {
	Content string `json:"content"`
}

func (wecomAdapter) Format() Format { return FormatWeCom }

func wecomFontColor(sev eventSeverity) string {
	switch sev {
	case severityRecovery:
		return "info"
	case severityProgress:
		return "comment"
	default:
		return "warning"
	}
}

func (wecomAdapter) BuildRequest(
	endpoint string,
	payload EventPayload,
	secret []byte,
	_ time.Time,
) (PreparedRequest, error) {
	color := wecomFontColor(classifyEventSeverity(payload.Event))
	header := fmt.Sprintf("### <font color=\"%s\">[NodeHealth] %s</font>\n", color, payload.Event)
	lines := buildMarkdownBulletLines(payload, 1500)
	content := truncateUTF8Bytes(header+strings.Join(lines, "\n"), maxWeComContentBytes)

	body, err := json.Marshal(wecomRequest{
		MsgType:  msgTypeMarkdown,
		Markdown: wecomMarkdown{Content: content},
	})
	if err != nil {
		return PreparedRequest{}, err
	}
	var headers map[string]string
	if len(secret) > 0 {
		headers = map[string]string{
			SignatureHeader: ComputeSignature(body, secret),
		}
	}
	return PreparedRequest{
		URL:     endpoint,
		Body:    body,
		Headers: headers,
	}, nil
}

func (wecomAdapter) CheckResponse(statusCode int, respBody []byte) (bool, error) {
	if retryable, err := checkHTTPStatus(statusCode); err != nil {
		return retryable, err
	}
	return checkErrCodeResponse("wecom", respBody, 45009, -1)
}

func checkErrCodeResponse(provider string, respBody []byte, retryableCodes ...int) (bool, error) {
	trimmed := bytes.TrimSpace(respBody)
	if len(trimmed) == 0 {
		return false, nil
	}
	var resp errCodeResponse
	if err := json.Unmarshal(trimmed, &resp); err != nil {
		return false, fmt.Errorf("parse %s webhook response: %w", provider, err)
	}
	if resp.ErrCode == nil || *resp.ErrCode == 0 {
		return false, nil
	}
	code := *resp.ErrCode
	retryable := slices.Contains(retryableCodes, code)
	return retryable, fmt.Errorf("%s webhook returned errcode %d: %s", provider, code, resp.ErrMsg)
}

// slackAdapter renders Slack / Mattermost Incoming Webhook attachment payloads.
type slackAdapter struct{}

type slackRequest struct {
	Text        string            `json:"text"`
	Attachments []slackAttachment `json:"attachments"`
}

type slackAttachment struct {
	Color  string `json:"color"`
	Text   string `json:"text"`
	Footer string `json:"footer,omitempty"`
	Ts     int64  `json:"ts,omitempty"`
}

func (slackAdapter) Format() Format { return FormatSlack }

func slackAttachmentColor(sev eventSeverity) string {
	switch sev {
	case severityRecovery:
		return "#2eb886"
	case severityWarning:
		return "#daa038"
	case severityProgress:
		return "#1d9bd1"
	default:
		return "#e01e5a"
	}
}

func (slackAdapter) BuildRequest(
	endpoint string,
	payload EventPayload,
	secret []byte,
	_ time.Time,
) (PreparedRequest, error) {
	summary := fmt.Sprintf("*[NodeHealth] %s*", payload.Event)
	if payload.Node != "" {
		summary = fmt.Sprintf("*[NodeHealth] %s* — `%s`", payload.Event, payload.Node)
	}
	att := slackAttachment{
		Color:  slackAttachmentColor(classifyEventSeverity(payload.Event)),
		Text:   strings.Join(buildMarkdownBulletLines(payload, maxCardMessageBytes), "\n"),
		Footer: "nodehealth/" + dashOrValue(payload.Version),
	}
	if !payload.Timestamp.IsZero() {
		att.Ts = payload.Timestamp.Unix()
	}
	body, err := json.Marshal(slackRequest{
		Text:        summary,
		Attachments: []slackAttachment{att},
	})
	if err != nil {
		return PreparedRequest{}, err
	}
	var headers map[string]string
	if len(secret) > 0 {
		headers = map[string]string{
			SignatureHeader: ComputeSignature(body, secret),
		}
	}
	return PreparedRequest{
		URL:     endpoint,
		Body:    body,
		Headers: headers,
	}, nil
}

func (slackAdapter) CheckResponse(statusCode int, _ []byte) (bool, error) {
	return checkHTTPStatus(statusCode)
}
