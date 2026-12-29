package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	signatureHeader      = "X-NodeHealth-Signature"
	signaturePrefix      = "sha256="
	defaultMaxBodyBytes  = 1 << 20
	maxResponseBodyBytes = 64 * 1024
)

type config struct {
	listenAddr       string
	wecomURL         string
	feishuURL        string
	feishuSignSecret string
	verifySecret     string
	httpTimeout      time.Duration
	dedupeTTL        time.Duration
	maxBodyBytes     int64
}

func envOrDefault(getenv func(string) string, key, fallback string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return fallback
}

func resolveInlineOrFile(inline, file string) (string, error) {
	inline = strings.TrimSpace(inline)
	file = strings.TrimSpace(file)
	if file == "" {
		return inline, nil
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", file, err)
	}
	return strings.TrimSpace(string(raw)), nil
}

func validateWebhookURL(name, raw string) error {
	if raw == "" {
		return nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid %s URL: %w", name, err)
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return fmt.Errorf("invalid %s URL scheme %q: must be http or https", name, parsed.Scheme)
	}
	if parsed.Host == "" {
		return fmt.Errorf("invalid %s URL: missing host", name)
	}
	return nil
}

func parseConfig(args []string, getenv func(string) string) (config, error) {
	fs := flag.NewFlagSet("webhook-adapter", flag.ContinueOnError)

	var (
		listen           = fs.String("listen", envOrDefault(getenv, "LISTEN_ADDR", ":8080"), "HTTP listen address")
		wecomURL         = fs.String("wecom-webhook-url", getenv("WECOM_WEBHOOK_URL"), "WeCom group bot webhook URL")
		wecomFile        = fs.String("wecom-webhook-file", getenv("WECOM_WEBHOOK_FILE"), "File containing the WeCom webhook URL")
		feishuURL        = fs.String("feishu-webhook-url", getenv("FEISHU_WEBHOOK_URL"), "Feishu custom bot webhook URL")
		feishuFile       = fs.String("feishu-webhook-file", getenv("FEISHU_WEBHOOK_FILE"), "File containing the Feishu webhook URL")
		feishuSecret     = fs.String("feishu-sign-secret", getenv("FEISHU_SIGN_SECRET"), "Feishu custom bot signing secret")
		feishuSecretFile = fs.String("feishu-sign-secret-file", getenv("FEISHU_SIGN_SECRET_FILE"), "File containing the Feishu signing secret")
		verifySecret     = fs.String("verify-secret", getenv("NODEHEALTH_WEBHOOK_SECRET"), "HMAC-SHA256 secret for verifying nodehealth webhook signatures")
		verifySecretFile = fs.String("verify-secret-file", getenv("NODEHEALTH_WEBHOOK_SECRET_FILE"), "File containing the nodehealth HMAC verification secret")
		timeout          = fs.Duration("timeout", 5*time.Second, "Per-attempt HTTP timeout for IM webhook requests")
		dedupeTTL        = fs.Duration("dedupe-ttl", 5*time.Minute, "How long to remember delivered payloads per target (0 disables dedupe)")
	)
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}

	wecomValue, err := resolveInlineOrFile(*wecomURL, *wecomFile)
	if err != nil {
		return config{}, fmt.Errorf("wecom webhook: %w", err)
	}
	feishuValue, err := resolveInlineOrFile(*feishuURL, *feishuFile)
	if err != nil {
		return config{}, fmt.Errorf("feishu webhook: %w", err)
	}
	feishuSecretValue, err := resolveInlineOrFile(*feishuSecret, *feishuSecretFile)
	if err != nil {
		return config{}, fmt.Errorf("feishu signing secret: %w", err)
	}
	verifyValue, err := resolveInlineOrFile(*verifySecret, *verifySecretFile)
	if err != nil {
		return config{}, fmt.Errorf("nodehealth HMAC secret: %w", err)
	}

	if wecomValue == "" && feishuValue == "" {
		return config{}, errors.New("no target configured: set -wecom-webhook-url/-wecom-webhook-file or -feishu-webhook-url/-feishu-webhook-file")
	}
	if err := validateWebhookURL("wecom webhook", wecomValue); err != nil {
		return config{}, err
	}
	if err := validateWebhookURL("feishu webhook", feishuValue); err != nil {
		return config{}, err
	}
	if *timeout <= 0 {
		return config{}, errors.New("timeout must be positive")
	}
	if *dedupeTTL < 0 {
		return config{}, errors.New("dedupe-ttl must not be negative")
	}
	if strings.TrimSpace(*listen) == "" {
		return config{}, errors.New("listen address must not be empty")
	}

	return config{
		listenAddr:       strings.TrimSpace(*listen),
		wecomURL:         wecomValue,
		feishuURL:        feishuValue,
		feishuSignSecret: feishuSecretValue,
		verifySecret:     verifyValue,
		httpTimeout:      *timeout,
		dedupeTTL:        *dedupeTTL,
		maxBodyBytes:     defaultMaxBodyBytes,
	}, nil
}

type adapter struct {
	cfg    config
	client *http.Client
	now    func() time.Time
	cache  *deliveryCache
	logger *slog.Logger
}

func newAdapter(cfg config) (*adapter, error) {
	if cfg.wecomURL == "" && cfg.feishuURL == "" {
		return nil, errors.New("no webhook target configured")
	}
	if cfg.httpTimeout <= 0 {
		cfg.httpTimeout = 5 * time.Second
	}
	if cfg.maxBodyBytes <= 0 {
		cfg.maxBodyBytes = defaultMaxBodyBytes
	}
	return &adapter{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.httpTimeout},
		now:    time.Now,
		cache:  newDeliveryCache(cfg.dedupeTTL),
		logger: slog.Default(),
	}, nil
}

func (a *adapter) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/events", a.handleEvents)
	mux.HandleFunc("/healthz", handleHealth)
	mux.HandleFunc("/readyz", handleHealth)
	return mux
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

type deliveryTarget struct {
	name string
	send func(context.Context, eventPayload) error
}

func (a *adapter) targets() []deliveryTarget {
	targets := make([]deliveryTarget, 0, 2)
	if a.cfg.wecomURL != "" {
		targets = append(targets, deliveryTarget{name: "wecom", send: a.sendWeCom})
	}
	if a.cfg.feishuURL != "" {
		targets = append(targets, deliveryTarget{name: "feishu", send: a.sendFeishu})
	}
	return targets
}

func (a *adapter) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, a.cfg.maxBodyBytes))
	if err != nil {
		http.Error(w, "request body unreadable or too large", http.StatusRequestEntityTooLarge)
		return
	}
	if a.cfg.verifySecret != "" && !verifySignature(body, r.Header.Get(signatureHeader), a.cfg.verifySecret) {
		a.logger.Warn("Rejected webhook request with invalid signature", "remoteAddr", r.RemoteAddr)
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	var payload eventPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(payload.Event) == "" {
		http.Error(w, "missing event field", http.StatusBadRequest)
		return
	}

	key := sha256Hex(body)
	now := a.now()
	var delivered, skipped, failures []string
	for _, target := range a.targets() {
		if a.cache.delivered(key, target.name, now) {
			skipped = append(skipped, target.name)
			continue
		}
		if err := target.send(r.Context(), payload); err != nil {
			failures = append(failures, target.name+": "+err.Error())
			a.logger.Error("Failed to deliver webhook alert",
				"provider", target.name, "event", payload.Event, "node", payload.Node, "err", err)
			continue
		}
		a.cache.mark(key, target.name, now)
		delivered = append(delivered, target.name)
		a.logger.Info("Delivered webhook alert",
			"provider", target.name, "event", payload.Event, "node", payload.Node)
	}

	if len(failures) > 0 {
		writeJSONResponse(w, http.StatusBadGateway, map[string]any{
			"status":    "failed",
			"delivered": delivered,
			"skipped":   skipped,
			"errors":    failures,
		})
		return
	}
	status := "delivered"
	if len(delivered) == 0 && len(skipped) > 0 {
		status = "duplicate"
	}
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"status":    status,
		"delivered": delivered,
		"skipped":   skipped,
	})
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func verifySignature(body []byte, header, secret string) bool {
	if !strings.HasPrefix(header, signaturePrefix) {
		return false
	}
	got, err := hex.DecodeString(strings.TrimPrefix(header, signaturePrefix))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

func sha256Hex(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

type wecomResponse struct {
	ErrCode *int   `json:"errcode"`
	ErrMsg  string `json:"errmsg"`
}

func (a *adapter) sendWeCom(ctx context.Context, p eventPayload) error {
	body, err := buildWeComBody(p)
	if err != nil {
		return fmt.Errorf("build wecom payload: %w", err)
	}
	raw, status, err := a.postJSON(ctx, a.cfg.wecomURL, body)
	if err != nil {
		return err
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return fmt.Errorf("wecom HTTP %d: %s", status, truncateUTF8(strings.TrimSpace(string(raw)), 256))
	}
	var resp wecomResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode wecom response: %w", err)
	}
	if resp.ErrCode == nil {
		return fmt.Errorf("wecom response missing errcode: %s", truncateUTF8(strings.TrimSpace(string(raw)), 256))
	}
	if *resp.ErrCode != 0 {
		return fmt.Errorf("wecom errcode %d: %s", *resp.ErrCode, resp.ErrMsg)
	}
	return nil
}

type feishuResponse struct {
	Code          *int   `json:"code"`
	Msg           string `json:"msg"`
	StatusCode    *int   `json:"StatusCode"`
	StatusMessage string `json:"StatusMessage"`
}

func (a *adapter) sendFeishu(ctx context.Context, p eventPayload) error {
	body, err := buildFeishuBody(p, a.cfg.feishuSignSecret, a.now())
	if err != nil {
		return fmt.Errorf("build feishu payload: %w", err)
	}
	raw, status, err := a.postJSON(ctx, a.cfg.feishuURL, body)
	if err != nil {
		return err
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return fmt.Errorf("feishu HTTP %d: %s", status, truncateUTF8(strings.TrimSpace(string(raw)), 256))
	}
	var resp feishuResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode feishu response: %w", err)
	}
	if resp.Code == nil && resp.StatusCode == nil {
		return fmt.Errorf("feishu response missing code: %s", truncateUTF8(strings.TrimSpace(string(raw)), 256))
	}
	if resp.Code != nil && *resp.Code != 0 {
		return fmt.Errorf("feishu code %d: %s", *resp.Code, resp.Msg)
	}
	if resp.StatusCode != nil && *resp.StatusCode != 0 {
		return fmt.Errorf("feishu StatusCode %d: %s", *resp.StatusCode, resp.StatusMessage)
	}
	return nil
}

func (a *adapter) postJSON(ctx context.Context, targetURL string, body []byte) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, 0, errors.New("create request: invalid target URL")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		// Strip *url.Error so webhook URLs containing bot tokens are never logged or returned.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, 0, fmt.Errorf("send request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("read response: %w", err)
	}
	return raw, resp.StatusCode, nil
}

type deliveryEntry struct {
	expires time.Time
	targets map[string]struct{}
}

type deliveryCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]*deliveryEntry
}

func newDeliveryCache(ttl time.Duration) *deliveryCache {
	return &deliveryCache{ttl: ttl, entries: make(map[string]*deliveryEntry)}
}

func (c *deliveryCache) delivered(key, target string, now time.Time) bool {
	if c.ttl <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return false
	}
	if !now.Before(entry.expires) {
		delete(c.entries, key)
		return false
	}
	_, ok = entry.targets[target]
	return ok
}

func (c *deliveryCache) mark(key, target string, now time.Time) {
	if c.ttl <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) > 4096 {
		c.pruneLocked(now)
	}
	entry, ok := c.entries[key]
	if !ok || !now.Before(entry.expires) {
		entry = &deliveryEntry{expires: now.Add(c.ttl), targets: make(map[string]struct{})}
		c.entries[key] = entry
	}
	entry.targets[target] = struct{}{}
}

func (c *deliveryCache) pruneLocked(now time.Time) {
	for key, entry := range c.entries {
		if !now.Before(entry.expires) {
			delete(c.entries, key)
		}
	}
}

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		slog.Error("Invalid webhook adapter configuration", "err", err)
		os.Exit(2)
	}
	ad, err := newAdapter(cfg)
	if err != nil {
		slog.Error("Failed to initialize webhook adapter", "err", err)
		os.Exit(2)
	}

	srv := &http.Server{
		Addr:              cfg.listenAddr,
		Handler:           ad.handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		slog.Info("Starting nodehealth webhook adapter",
			"listen", cfg.listenAddr, "wecomEnabled", cfg.wecomURL != "",
			"feishuEnabled", cfg.feishuURL != "", "hmacVerify", cfg.verifySecret != "")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		slog.Info("Shutting down nodehealth webhook adapter")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Error("Graceful shutdown failed", "err", err)
		}
	case err := <-errCh:
		slog.Error("Webhook adapter server failed", "err", err)
		os.Exit(1)
	}
}
