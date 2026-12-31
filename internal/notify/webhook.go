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

// Package notify provides asynchronous external notifications for nodehealth events.
package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

const (
	// DefaultPayloadVersion is the schema version included in webhook payloads.
	DefaultPayloadVersion = "v1alpha1"

	// DefaultTimeout is the default HTTP request timeout for webhook delivery.
	DefaultTimeout = 5 * time.Second

	// DefaultQueueSize is the default bounded channel capacity for asynchronous delivery.
	DefaultQueueSize = 256

	// DefaultMaxAttempts is the default maximum number of delivery attempts per event.
	DefaultMaxAttempts = 3

	// DefaultInitialBackoff is the default base delay for exponential backoff retries.
	DefaultInitialBackoff = 1 * time.Second

	// DefaultMaxBackoff caps the delay between delivery retries, including delays
	// requested by a server via Retry-After.
	DefaultMaxBackoff = 30 * time.Second

	// DefaultCircuitFailureThreshold is the default consecutive failure count that opens the circuit breaker.
	DefaultCircuitFailureThreshold = 5

	// DefaultCircuitCooldown is the default cooldown period before the circuit breaker allows a half-open probe.
	DefaultCircuitCooldown = 30 * time.Second

	// DefaultShutdownDrainTimeout caps best-effort flushing of buffered events on shutdown.
	DefaultShutdownDrainTimeout = 5 * time.Second

	// SignatureHeader is the HTTP header carrying the HMAC-SHA256 payload signature.
	SignatureHeader = "X-NodeHealth-Signature"

	// EventHeader is the HTTP header carrying the event name.
	EventHeader = "X-NodeHealth-Event"

	// SignaturePrefix is prepended to the hex-encoded HMAC-SHA256 digest.
	SignaturePrefix = "sha256="

	// Standard webhook event names.
	EventNodeQuarantined           = "NodeQuarantined"
	EventQuarantineBlockedByBudget = "QuarantineBlockedByBudget"
	EventDomainFaultDetected       = "DomainFaultDetected"
	EventDiagnosticFailed          = "DiagnosticFailed"
	EventDiagnosticInconclusive    = "DiagnosticInconclusive"
	EventNodeDrainPending          = "NodeDrainPending"
	EventNodeDrained               = "NodeDrained"
	EventNodeDrainTimeout          = "NodeDrainTimeout"
	EventNodeRecovered             = "NodeRecovered"
	EventNodeFlappingDetected      = "NodeFlappingDetected"
	EventNodeSuspected             = "NodeSuspected"
	EventStandbyUnavailable        = "StandbyUnavailable"
	EventNodeRemediationRequested  = "NodeRemediationRequested"
	EventNodeRepairRequired        = "NodeRepairRequired"

	// Delivery result labels passed to OnSent.
	ResultSucceeded   = "succeeded"
	ResultFailed      = "failed"
	ResultCircuitOpen = "circuit_open"

	maxResponseDrainBytes = 4096
	maxSecretFileBytes    = 64 * 1024
)

var (
	// alwaysBlockedPrefixes are non-routable, broadcast, documentation, NAT64,
	// or cloud instance metadata CIDRs that are ALWAYS blocked regardless of AllowPrivateIPs.
	alwaysBlockedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),          // RFC 1122 "this network"
		netip.MustParsePrefix("100.100.100.200/32"), // Alibaba Cloud IMDS
		netip.MustParsePrefix("192.0.0.0/24"),       // RFC 6890 IETF protocol assignments
		netip.MustParsePrefix("192.0.2.0/24"),       // RFC 5737 TEST-NET-1
		netip.MustParsePrefix("198.18.0.0/15"),      // RFC 2544 benchmarking
		netip.MustParsePrefix("198.51.100.0/24"),    // RFC 5737 TEST-NET-2
		netip.MustParsePrefix("203.0.113.0/24"),     // RFC 5737 TEST-NET-3
		netip.MustParsePrefix("240.0.0.0/4"),        // RFC 1112 reserved + 255.255.255.255 broadcast
		netip.MustParsePrefix("64:ff9b::/96"),       // RFC 6052 NAT64 well-known prefix
		netip.MustParsePrefix("64:ff9b:1::/48"),     // RFC 8215 NAT64 local-use prefix
		netip.MustParsePrefix("100::/64"),           // RFC 6666 discard-only
		netip.MustParsePrefix("2001:db8::/32"),      // RFC 3849 documentation
		netip.MustParsePrefix("2001::/32"),          // RFC 4380 Teredo tunneling
		netip.MustParsePrefix("2001:2::/48"),        // RFC 5180 IPv6 benchmarking
		netip.MustParsePrefix("2001:10::/28"),       // RFC 4843 ORCHID
		netip.MustParsePrefix("2001:20::/28"),       // RFC 7343 ORCHIDv2
		netip.MustParsePrefix("2002::/16"),          // RFC 3056 6to4 tunneling
		netip.MustParsePrefix("::ffff:0:0:0/96"),    // RFC 2765 SIIT IPv4-translated
		netip.MustParsePrefix("fec0::/10"),          // RFC 3879 deprecated site-local
		netip.MustParsePrefix("fd00:ec2::254/128"),  // AWS IMDSv2 IPv6 endpoint
	}

	// ipv4CompatiblePrefix matches deprecated RFC 4291 IPv4-compatible IPv6 addresses
	// (e.g. ::169.254.169.254), blocked unless equal to loopback ::1.
	ipv4CompatiblePrefix = netip.MustParsePrefix("::/96")

	// privateOnlyPrefixes are shared/private address spaces blocked unless AllowPrivateIPs is true.
	privateOnlyPrefixes = []netip.Prefix{
		netip.MustParsePrefix("100.64.0.0/10"), // RFC 6598 CGNAT shared address space
	}
)

var errBlockedTargetIP = errors.New("webhook target IP blocked")

// ValidEvents returns all event names that may be subscribed via webhook configuration,
// including opt-in events that are not part of DefaultEvents.
func ValidEvents() []string {
	valid := append(DefaultEvents(), EventNodeSuspected)
	slices.Sort(valid)
	return valid
}

var validEventSet = func() map[string]struct{} {
	set := make(map[string]struct{}, len(ValidEvents()))
	for _, ev := range ValidEvents() {
		set[ev] = struct{}{}
	}
	return set
}()

// DefaultEvents returns a copy of the default subscribed webhook event names.
func DefaultEvents() []string {
	return []string{
		EventNodeQuarantined,
		EventQuarantineBlockedByBudget,
		EventDomainFaultDetected,
		EventDiagnosticFailed,
		EventDiagnosticInconclusive,
		EventNodeDrainPending,
		EventNodeDrained,
		EventNodeDrainTimeout,
		EventNodeRecovered,
		EventNodeFlappingDetected,
		EventStandbyUnavailable,
		EventNodeRemediationRequested,
		EventNodeRepairRequired,
	}
}

// EventPayload is the standardized JSON payload delivered to external webhook endpoints.
type EventPayload struct {
	Version   string                        `json:"version"`
	Event     string                        `json:"event"`
	Timestamp time.Time                     `json:"timestamp"`
	Cluster   string                        `json:"cluster,omitempty"`
	Policy    string                        `json:"policy,omitempty"`
	Node      string                        `json:"node"`
	Layer     string                        `json:"layer,omitempty"`
	Reason    string                        `json:"reason,omitempty"`
	Report    string                        `json:"report,omitempty"`
	Metric    *nhv1alpha1.DiagnosticMetric  `json:"metric,omitempty"`
	Metrics   []nhv1alpha1.DiagnosticMetric `json:"metrics,omitempty"`
	Message   string                        `json:"message,omitempty"`
}

// Notifier dispatches nodehealth lifecycle events without blocking the caller.
type Notifier interface {
	Notify(payload EventPayload)
}

// NoopNotifier discards all events.
type NoopNotifier struct{}

// Notify implements Notifier by ignoring the event.
func (NoopNotifier) Notify(EventPayload) {}

// WebhookConfig configures a WebhookNotifier.
type WebhookConfig struct {
	// URL is the target webhook endpoint. Must use https:// unless AllowHTTP is true.
	// Mutually exclusive with URLFile.
	URL string

	// URLFile is an optional path to a file containing the target webhook URL
	// (e.g. a mounted Secret so IM bot tokens are not exposed in container args),
	// hot-reloaded on file updates. Mutually exclusive with URL.
	URLFile string

	// Format selects the outbound payload wire format ("generic" default, "feishu",
	// "dingtalk", "wecom", or "slack").
	Format Format

	// AllowHTTP permits plain http:// webhook URLs (for in-cluster or local testing).
	AllowHTTP bool

	// AllowPrivateIPs permits webhook connections to loopback and private (RFC1918/ULA) IP addresses.
	// Link-local (including cloud metadata 169.254.169.254), unspecified, and multicast addresses are always blocked.
	AllowPrivateIPs bool

	// AllowProxy permits honoring HTTP_PROXY/HTTPS_PROXY environment variables.
	// Disabled by default so outbound connections always pass through the
	// dialer's SSRF target IP validator directly.
	AllowProxy bool

	// ShutdownDrainTimeout bounds how long Start waits to flush already-queued
	// events after ctx cancellation. Defaults to DefaultShutdownDrainTimeout (5s).
	ShutdownDrainTimeout time.Duration

	// SecretFile is an optional path to a file containing the HMAC-SHA256 signing secret.
	SecretFile string

	// AuthHeaderFile is an optional path to a file containing the Authorization
	// HTTP header value (e.g. "Bearer <token>"), hot-reloaded on file updates.
	AuthHeaderFile string

	// Events filters which payload.Event values are delivered. Empty defaults to DefaultEvents().
	Events []string

	// Timeout is the per-attempt HTTP timeout. Defaults to 5s.
	Timeout time.Duration

	// ClusterName populates EventPayload.Cluster when not already set on the payload.
	ClusterName string

	// QueueSize is the bounded async buffer capacity. Defaults to 256.
	QueueSize int

	// OnSent is an optional callback invoked after each delivery attempt sequence completes or is short-circuited.
	OnSent func(event, result string)

	// OnDropped is an optional callback invoked when an event is dropped because the queue is full.
	OnDropped func(event string)

	// MaxAttempts is the maximum number of delivery attempts per event. Defaults to 3.
	MaxAttempts int

	// InitialBackoff is the delay after the first failed attempt; subsequent retries double it. Defaults to 1s.
	InitialBackoff time.Duration

	// MaxBackoff caps the delay between delivery retries. Defaults to 30s.
	MaxBackoff time.Duration

	// CircuitFailureThreshold is the consecutive failure count that trips the circuit breaker. Defaults to 5.
	CircuitFailureThreshold int

	// CircuitCooldown is how long the circuit breaker stays open before probing. Defaults to 30s.
	CircuitCooldown time.Duration

	// HTTPClient optionally supplies a base HTTP client (e.g. for custom TLS roots in tests).
	// Redirect following is always disabled regardless of the supplied client configuration.
	HTTPClient *http.Client

	// Now optionally overrides time.Now for deterministic testing.
	Now func() time.Time

	// Logger optionally overrides the default controller-runtime logger.
	Logger logr.Logger
}

type reloadingSecret struct {
	path         string
	kind         string
	mu           sync.RWMutex
	value        []byte
	modTime      time.Time
	size         int64
	resolvedPath string
}

func newReloadingSecret(path, kind string) (*reloadingSecret, error) {
	if path == "" {
		return nil, nil
	}
	val, modTime, size, resolvedPath, err := loadSecretFile(path, kind)
	if err != nil {
		return nil, err
	}
	return &reloadingSecret{
		path:         path,
		kind:         kind,
		value:        val,
		modTime:      modTime,
		size:         size,
		resolvedPath: resolvedPath,
	}, nil
}

func (r *reloadingSecret) current(logger logr.Logger, endpoint string) []byte {
	if r == nil {
		return nil
	}
	info, err := os.Stat(r.path)
	if err != nil {
		logger.Error(err, "Failed to stat webhook credential file, keeping previous value",
			"kind", r.kind,
			"endpoint", SanitizeURLForLog(endpoint),
		)
		r.mu.RLock()
		val := r.value
		r.mu.RUnlock()
		return val
	}
	resolved, _ := filepath.EvalSymlinks(r.path)

	r.mu.RLock()
	unchanged := info.ModTime().Equal(r.modTime) && info.Size() == r.size && resolved == r.resolvedPath
	val := r.value
	r.mu.RUnlock()
	if unchanged {
		return val
	}

	newVal, modTime, size, resolvedPath, err := loadSecretFile(r.path, r.kind)
	if err != nil {
		logger.Error(err, "Failed to reload webhook credential file, keeping previous value",
			"kind", r.kind,
			"endpoint", SanitizeURLForLog(endpoint),
		)
		return val
	}

	r.mu.Lock()
	r.value = newVal
	r.modTime = modTime
	r.size = size
	r.resolvedPath = resolvedPath
	r.mu.Unlock()
	logger.Info("Reloaded webhook credential file",
		"kind", r.kind,
		"endpoint", SanitizeURLForLog(endpoint),
	)
	return newVal
}

// WebhookNotifier delivers nodehealth events to an HTTP(S) webhook asynchronously
// via a bounded queue, exponential backoff retries, and a consecutive-failure circuit breaker.
type WebhookNotifier struct {
	endpoint                string
	endpointSecret          *reloadingSecret
	allowHTTP               bool
	allowPrivateIPs         bool
	allowProxy              bool
	adapter                 Adapter
	signingSecret           *reloadingSecret
	authHeader              *reloadingSecret
	events                  map[string]struct{}
	clusterName             string
	client                  *http.Client
	queue                   chan EventPayload
	onSent                  func(event, result string)
	onDropped               func(event string)
	maxAttempts             int
	initialBackoff          time.Duration
	maxBackoff              time.Duration
	circuitFailureThreshold int
	circuitCooldown         time.Duration
	shutdownDrainTimeout    time.Duration
	now                     func() time.Time
	logger                  logr.Logger

	// Circuit breaker state, accessed exclusively by the Start worker goroutine.
	consecutiveFailures int
	circuitOpenUntil    time.Time
	circuitOpen         atomic.Bool
}

var (
	_ Notifier                     = (*WebhookNotifier)(nil)
	_ manager.Runnable             = (*WebhookNotifier)(nil)
	_ metrics.WebhookStatsProvider = (*WebhookNotifier)(nil)
)

// WebhookQueueLength implements metrics.WebhookStatsProvider in lock-free O(1).
func (w *WebhookNotifier) WebhookQueueLength() int {
	return len(w.queue)
}

// WebhookCircuitOpen implements metrics.WebhookStatsProvider in lock-free O(1).
func (w *WebhookNotifier) WebhookCircuitOpen() bool {
	return w.circuitOpen.Load()
}

// NewWebhookNotifier validates cfg and constructs a WebhookNotifier ready to be started.
func NewWebhookNotifier(cfg WebhookConfig) (*WebhookNotifier, error) {
	rawURL := strings.TrimSpace(cfg.URL)
	rawURLFile := strings.TrimSpace(cfg.URLFile)
	if rawURL != "" && rawURLFile != "" {
		return nil, errors.New("webhook URL and URLFile are mutually exclusive")
	}

	adapter, err := NewAdapter(cfg.Format)
	if err != nil {
		return nil, err
	}

	endpointSecret, err := newReloadingSecret(rawURLFile, "url")
	if err != nil {
		return nil, err
	}
	if endpointSecret != nil {
		rawURL = string(endpointSecret.value)
	}
	if err := validateWebhookURL(rawURL, cfg.AllowHTTP, cfg.AllowPrivateIPs, cfg.AllowProxy); err != nil {
		return nil, err
	}

	signingSecret, err := newReloadingSecret(cfg.SecretFile, "signing-secret")
	if err != nil {
		return nil, err
	}
	authHeader, err := newReloadingSecret(cfg.AuthHeaderFile, "auth-header")
	if err != nil {
		return nil, err
	}

	if err := validateConfiguredEvents(cfg.Events); err != nil {
		return nil, err
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}

	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = DefaultQueueSize
	}

	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}

	initialBackoff := cfg.InitialBackoff
	if initialBackoff <= 0 {
		initialBackoff = DefaultInitialBackoff
	}

	maxBackoff := cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = DefaultMaxBackoff
	}
	if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}

	failureThreshold := cfg.CircuitFailureThreshold
	if failureThreshold <= 0 {
		failureThreshold = DefaultCircuitFailureThreshold
	}

	cooldown := cfg.CircuitCooldown
	if cooldown <= 0 {
		cooldown = DefaultCircuitCooldown
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	logger := cfg.Logger
	if logger.GetSink() == nil {
		logger = log.Log.WithName("webhook-notifier")
	}

	shutdownDrainTimeout := cfg.ShutdownDrainTimeout
	if shutdownDrainTimeout <= 0 {
		shutdownDrainTimeout = DefaultShutdownDrainTimeout
	}

	httpClient := buildHTTPClient(cfg.HTTPClient, timeout, cfg.AllowPrivateIPs, cfg.AllowProxy)

	return &WebhookNotifier{
		endpoint:                rawURL,
		endpointSecret:          endpointSecret,
		allowHTTP:               cfg.AllowHTTP,
		allowPrivateIPs:         cfg.AllowPrivateIPs,
		allowProxy:              cfg.AllowProxy,
		adapter:                 adapter,
		signingSecret:           signingSecret,
		authHeader:              authHeader,
		events:                  buildEventSet(cfg.Events),
		clusterName:             cfg.ClusterName,
		client:                  httpClient,
		queue:                   make(chan EventPayload, queueSize),
		onSent:                  cfg.OnSent,
		onDropped:               cfg.OnDropped,
		maxAttempts:             maxAttempts,
		initialBackoff:          initialBackoff,
		maxBackoff:              maxBackoff,
		circuitFailureThreshold: failureThreshold,
		circuitCooldown:         cooldown,
		shutdownDrainTimeout:    shutdownDrainTimeout,
		now:                     nowFn,
		logger:                  logger,
	}, nil
}

// Notify enqueues a webhook event without blocking. Events that do not match the
// configured event filter are silently ignored; events arriving when the queue is
// full are dropped and reported via OnDropped.
func (w *WebhookNotifier) Notify(payload EventPayload) {
	if _, ok := w.events[payload.Event]; !ok {
		return
	}

	if payload.Version == "" {
		payload.Version = DefaultPayloadVersion
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = w.now().UTC()
	}
	if payload.Cluster == "" && w.clusterName != "" {
		payload.Cluster = w.clusterName
	}
	if payload.Metric != nil {
		metricCopy := *payload.Metric
		payload.Metric = &metricCopy
	}
	if len(payload.Metrics) > 0 {
		payload.Metrics = slices.Clone(payload.Metrics)
	}

	select {
	case w.queue <- payload:
	default:
		w.logger.Info("Dropped webhook event because queue is full",
			"event", payload.Event,
			"node", payload.Node,
			"queueSize", cap(w.queue),
		)
		if w.onDropped != nil {
			w.onDropped(payload.Event)
		}
	}
}

// Start runs the background delivery worker until ctx is canceled, then performs
// a bounded best-effort drain of any buffered events before returning.
// It implements controller-runtime's manager.Runnable interface.
func (w *WebhookNotifier) Start(ctx context.Context) error {
	defer w.client.CloseIdleConnections()
	for {
		if ctx.Err() != nil {
			w.drainOnShutdown(nil)
			return nil
		}
		select {
		case <-ctx.Done():
			w.drainOnShutdown(nil)
			return nil
		case payload := <-w.queue:
			if ctx.Err() != nil {
				w.drainOnShutdown(&payload)
				return nil
			}
			if w.handlePayload(ctx, payload, w.maxAttempts) {
				// ctx was canceled while this payload was in flight (e.g. waiting
				// in retry backoff). Hand it to the bounded shutdown drain instead
				// of dropping it. This is at-least-once: the final attempt may be
				// duplicated if the request was already sent before cancellation.
				w.drainOnShutdown(&payload)
				return nil
			}
		}
	}
}

func (w *WebhookNotifier) drainOnShutdown(first *EventPayload) {
	if first == nil && len(w.queue) == 0 {
		return
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), w.shutdownDrainTimeout)
	defer cancel()
	if first != nil {
		w.handlePayload(drainCtx, *first, 1)
	}
	for {
		select {
		case <-drainCtx.Done():
			return
		case payload := <-w.queue:
			w.handlePayload(drainCtx, payload, 1)
		default:
			return
		}
	}
}

// ComputeSignature computes the X-NodeHealth-Signature header value for body using secret.
func ComputeSignature(body, secret []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(body)
	return SignaturePrefix + hex.EncodeToString(mac.Sum(nil))
}

func (w *WebhookNotifier) currentEndpoint() string {
	if w.endpointSecret == nil {
		return w.endpoint
	}
	candidate := strings.TrimSpace(string(w.endpointSecret.current(w.logger, w.endpoint)))
	if candidate == "" || candidate == w.endpoint {
		return w.endpoint
	}
	if err := validateWebhookURL(candidate, w.allowHTTP, w.allowPrivateIPs, w.allowProxy); err != nil {
		w.logger.Error(err, "Rejected rotated webhook URL file, keeping previous endpoint",
			"endpoint", SanitizeURLForLog(w.endpoint),
		)
		return w.endpoint
	}
	w.endpoint = candidate
	return w.endpoint
}

// handlePayload delivers a single payload. It reports true when delivery was
// abandoned because ctx was canceled mid-flight, so the caller can retry it in
// the shutdown drain rather than dropping the event.
func (w *WebhookNotifier) handlePayload(ctx context.Context, payload EventPayload, maxAttempts int) bool {
	now := w.now()
	halfOpen := false

	if !w.circuitOpenUntil.IsZero() {
		if now.Before(w.circuitOpenUntil) {
			w.logger.Info("Skipped webhook delivery because circuit breaker is open",
				"event", payload.Event,
				"node", payload.Node,
				"retryAfter", w.circuitOpenUntil.Sub(now),
			)
			w.recordSent(payload.Event, ResultCircuitOpen)
			return false
		}
		halfOpen = true
	}

	endpoint := w.currentEndpoint()
	secret := w.signingSecret.current(w.logger, endpoint)
	prepared, err := w.adapter.BuildRequest(endpoint, payload, secret, now)
	if err != nil {
		w.logger.Error(err, "Failed to build webhook request payload",
			"format", w.adapter.Format(),
			"event", payload.Event,
			"node", payload.Node,
		)
		w.recordSent(payload.Event, ResultFailed)
		return false
	}

	attempts := maxAttempts
	if halfOpen {
		attempts = 1
	}

	err = w.deliverWithRetry(ctx, payload.Event, prepared, attempts)
	if err == nil {
		if halfOpen {
			w.logger.Info("Closed webhook circuit breaker after successful delivery",
				"event", payload.Event,
				"node", payload.Node,
			)
		}
		w.consecutiveFailures = 0
		w.circuitOpenUntil = time.Time{}
		w.circuitOpen.Store(false)
		w.recordSent(payload.Event, ResultSucceeded)
		return false
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
		return true
	}

	w.consecutiveFailures++
	if halfOpen {
		w.circuitOpenUntil = w.now().Add(w.circuitCooldown)
		w.circuitOpen.Store(true)
		w.logger.Error(err, "Reopened webhook circuit breaker after probe failure",
			"endpoint", SanitizeURLForLog(w.endpoint),
			"event", payload.Event,
			"node", payload.Node,
			"cooldown", w.circuitCooldown,
		)
	} else if w.consecutiveFailures >= w.circuitFailureThreshold {
		w.circuitOpenUntil = w.now().Add(w.circuitCooldown)
		w.circuitOpen.Store(true)
		w.logger.Error(err, "Opened webhook circuit breaker after consecutive failures",
			"endpoint", SanitizeURLForLog(w.endpoint),
			"event", payload.Event,
			"node", payload.Node,
			"consecutiveFailures", w.consecutiveFailures,
			"cooldown", w.circuitCooldown,
		)
	} else {
		w.logger.Error(err, "Failed to deliver webhook event",
			"endpoint", SanitizeURLForLog(w.endpoint),
			"event", payload.Event,
			"node", payload.Node,
			"consecutiveFailures", w.consecutiveFailures,
		)
	}

	w.recordSent(payload.Event, ResultFailed)
	return false
}

func (w *WebhookNotifier) deliverWithRetry(
	ctx context.Context,
	event string,
	prepared PreparedRequest,
	maxAttempts int,
) error {
	var lastErr error
	backoff := w.initialBackoff

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		retryable, err := w.sendOnce(ctx, event, prepared)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retryable || attempt == maxAttempts {
			return lastErr
		}

		delay := min(backoff, w.maxBackoff)
		var retryAfter *retryAfterError
		if errors.As(err, &retryAfter) && retryAfter.delay > 0 {
			delay = min(retryAfter.delay, w.maxBackoff)
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
	}

	return lastErr
}

func (w *WebhookNotifier) sendOnce(
	ctx context.Context,
	event string,
	prepared PreparedRequest,
) (retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, prepared.URL, bytes.NewReader(prepared.Body))
	if err != nil {
		return false, fmt.Errorf("build webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "nodehealth-controller/"+DefaultPayloadVersion)
	req.Header.Set(EventHeader, event)
	for k, v := range prepared.Headers {
		req.Header.Set(k, v)
	}
	if auth := w.authHeader.current(w.logger, prepared.URL); len(auth) > 0 {
		req.Header.Set("Authorization", string(auth))
	}

	resp, err := w.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			sanitized := *urlErr
			sanitized.URL = SanitizeURLForLog(urlErr.URL)
			err = &sanitized
		}
		if errors.Is(err, errBlockedTargetIP) {
			return false, fmt.Errorf("send webhook request: %w", err)
		}
		return true, fmt.Errorf("send webhook request: %w", err)
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseDrainBytes))
	retryAfterHeader := resp.Header.Get("Retry-After")
	statusCode := resp.StatusCode
	_ = resp.Body.Close()

	retryable, checkErr := w.adapter.CheckResponse(statusCode, respBody)
	if checkErr != nil && retryable && (statusCode == http.StatusTooManyRequests || statusCode == http.StatusServiceUnavailable) {
		if delay, ok := parseRetryAfter(retryAfterHeader, w.now()); ok {
			return true, &retryAfterError{delay: delay, err: checkErr}
		}
	}
	return retryable, checkErr
}

// retryAfterError wraps a retryable delivery error with the delay requested by
// the server via the Retry-After response header.
type retryAfterError struct {
	delay time.Duration
	err   error
}

func (e *retryAfterError) Error() string { return e.err.Error() }
func (e *retryAfterError) Unwrap() error { return e.err }

// parseRetryAfter parses an HTTP Retry-After header value (delay-seconds or
// HTTP-date) relative to now. Non-positive or malformed values report ok=false.
func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(value, 10, 64); err == nil {
		if secs <= 0 {
			return 0, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if when, err := http.ParseTime(value); err == nil {
		delay := when.Sub(now)
		if delay <= 0 {
			return 0, false
		}
		return delay, true
	}
	return 0, false
}

func (w *WebhookNotifier) recordSent(event, result string) {
	if w.onSent != nil {
		w.onSent(event, result)
	}
}

func validateWebhookURL(rawURL string, allowHTTP, allowPrivateIPs, allowProxy bool) error {
	if strings.TrimSpace(rawURL) == "" {
		return errors.New("webhook URL must not be empty")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("parse webhook URL: %w", err)
	}
	if parsed.Host == "" {
		return errors.New("webhook URL must include a host")
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !allowHTTP {
			return errors.New("webhook URL must use https:// unless AllowHTTP is enabled")
		}
	default:
		return fmt.Errorf("unsupported webhook URL scheme %q", parsed.Scheme)
	}
	if host := parsed.Hostname(); host != "" {
		if ip, err := netip.ParseAddr(host); err == nil {
			// Always fail fast on universally forbidden literal targets (cloud metadata,
			// link-local, unspecified, multicast, NAT64/6to4/Teredo, broadcast, zoned IPv6),
			// and also block private/loopback literals when AllowProxy is enabled without
			// AllowPrivateIPs (because proxied connections bypass direct dialer IP checks).
			effectiveAllowPrivate := !allowProxy || allowPrivateIPs
			if err := validateTargetIP(ip, effectiveAllowPrivate); err != nil {
				return fmt.Errorf("invalid webhook target IP: %w", err)
			}
		}
	}
	return nil
}

var secretWebhookPathPrefixes = []string{
	"/open-apis/bot/v2/hook/",
	"/services/",
	"/api/webhooks/",
}

// SanitizeURLForLog strips userinfo, query parameters, fragments, and known IM
// bot path tokens from a URL so credentials embedded in webhook URLs are never
// written to logs.
func SanitizeURLForLog(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "<invalid-url>"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	parsed.RawFragment = ""
	parsed.ForceQuery = false
	for _, prefix := range secretWebhookPathPrefixes {
		if strings.HasPrefix(parsed.Path, prefix) && len(parsed.Path) > len(prefix) {
			parsed.Path = prefix + "REDACTED"
			parsed.RawPath = ""
			break
		}
	}
	return parsed.String()
}

func loadSecretFile(path, kind string) ([]byte, time.Time, int64, string, error) {
	resolved, _ := filepath.EvalSymlinks(path)
	f, err := os.Open(path)
	if err != nil {
		return nil, time.Time{}, 0, "", fmt.Errorf("read webhook %s file: %w", kind, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, time.Time{}, 0, "", fmt.Errorf("stat webhook %s file: %w", kind, err)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxSecretFileBytes+1))
	if err != nil {
		return nil, time.Time{}, 0, "", fmt.Errorf("read webhook %s file: %w", kind, err)
	}
	if len(raw) > maxSecretFileBytes {
		return nil, time.Time{}, 0, "", fmt.Errorf("webhook %s file %q exceeds max size %d bytes", kind, path, maxSecretFileBytes)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, time.Time{}, 0, "", fmt.Errorf("webhook %s file %q is empty", kind, path)
	}
	if (kind == "auth-header" || kind == "url") && bytes.ContainsAny(trimmed, "\r\n") {
		return nil, time.Time{}, 0, "", fmt.Errorf("webhook %s file %q must not contain newline characters", kind, path)
	}
	return trimmed, info.ModTime(), info.Size(), resolved, nil
}

func validateTargetAddress(address string, allowPrivateIPs bool) error {
	addrPort, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("parse target address %q: %w", address, err)
	}
	return validateTargetIP(addrPort.Addr(), allowPrivateIPs)
}

func validateTargetIP(ip netip.Addr, allowPrivateIPs bool) error {
	if !ip.IsValid() {
		return fmt.Errorf("%w: invalid address", errBlockedTargetIP)
	}
	// Reject IPv6 zone identifiers (e.g. %eth0): netip.Prefix.Contains always
	// returns false for zoned addresses, which would otherwise bypass all IPv6
	// SSRF prefixes (IMDSv2, NAT64, 6to4, Teredo).
	if ip.Zone() != "" {
		return fmt.Errorf("%w: zoned address %s", errBlockedTargetIP, ip)
	}
	ip = ip.Unmap()
	if ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return fmt.Errorf("%w: %s", errBlockedTargetIP, ip)
	}
	if ip.Is6() && ipv4CompatiblePrefix.Contains(ip) && !ip.IsLoopback() {
		return fmt.Errorf("%w: %s", errBlockedTargetIP, ip)
	}
	for _, p := range alwaysBlockedPrefixes {
		if p.Contains(ip) {
			return fmt.Errorf("%w: %s", errBlockedTargetIP, ip)
		}
	}
	if !allowPrivateIPs {
		if ip.IsLoopback() || ip.IsPrivate() {
			return fmt.Errorf("%w: %s", errBlockedTargetIP, ip)
		}
		for _, p := range privateOnlyPrefixes {
			if p.Contains(ip) {
				return fmt.Errorf("%w: %s", errBlockedTargetIP, ip)
			}
		}
	}
	return nil
}

func buildHTTPClient(base *http.Client, timeout time.Duration, allowPrivateIPs, allowProxy bool) *http.Client {
	var client *http.Client
	if base != nil {
		copied := *base
		copied.Timeout = timeout
		client = &copied
	} else {
		dialer := &net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
			Control: func(_ string, address string, _ syscall.RawConn) error {
				return validateTargetAddress(address, allowPrivateIPs)
			},
		}
		var proxyFunc func(*http.Request) (*url.URL, error)
		if allowProxy {
			proxyFunc = http.ProxyFromEnvironment
		}
		transport := &http.Transport{
			Proxy:                 proxyFunc,
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
			},
		}
		client = &http.Client{
			Timeout:   timeout,
			Transport: transport,
		}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client
}

// ValidateEvents reports an error if events contains a name that is not one of ValidEvents.
func ValidateEvents(events []string) error {
	return validateConfiguredEvents(events)
}

func validateConfiguredEvents(events []string) error {
	unknown := make([]string, 0)
	for _, ev := range events {
		trimmed := strings.TrimSpace(ev)
		if trimmed == "" {
			continue
		}
		if _, ok := validEventSet[trimmed]; !ok {
			unknown = append(unknown, trimmed)
		}
	}
	if len(unknown) > 0 {
		return fmt.Errorf("unknown webhook event(s) %s (valid events: %s)",
			strings.Join(unknown, ", "), strings.Join(ValidEvents(), ", "))
	}
	return nil
}

func buildEventSet(events []string) map[string]struct{} {
	source := events
	if len(source) == 0 {
		source = DefaultEvents()
	}
	set := make(map[string]struct{}, len(source))
	for _, ev := range source {
		trimmed := strings.TrimSpace(ev)
		if trimmed != "" {
			set[trimmed] = struct{}{}
		}
	}
	if len(set) == 0 {
		for _, ev := range DefaultEvents() {
			set[ev] = struct{}{}
		}
	}
	return set
}
