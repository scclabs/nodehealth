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

package main

import (
	"flag"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

func TestHelmDeploymentFlagsMatchCLI(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	deployPath := filepath.Join("..", "charts", "nodehealth", "templates", "deployment.yaml")
	raw, err := os.ReadFile(deployPath)
	if err != nil {
		t.Fatalf("read %s: %v", deployPath, err)
	}

	argsBlock := extractContainerArgsBlock(string(raw))
	if argsBlock == "" {
		t.Fatalf("failed to locate container args block in %s", deployPath)
	}

	re := regexp.MustCompile(`--([a-z0-9-]+)`)
	matches := re.FindAllStringSubmatch(argsBlock, -1)
	if len(matches) == 0 {
		t.Fatalf("no CLI flags found in %s args block", deployPath)
	}

	seen := make(map[string]struct{}, len(matches))
	for _, m := range matches {
		name := m[1]
		if strings.HasPrefix(name, "zap-") {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		if fs.Lookup(name) == nil {
			t.Errorf("Helm deployment.yaml references unknown CLI flag --%s", name)
		}
	}

	// Reverse contract: every CLI flag registered by manager (except explicit
	// binary-only flags) must be wired in charts/nodehealth/templates/deployment.yaml.
	binaryOnlyFlags := map[string]struct{}{
		"version":      {},
		"enable-http2": {},
	}
	fs.VisitAll(func(f *flag.Flag) {
		if _, skip := binaryOnlyFlags[f.Name]; skip {
			return
		}
		if _, wired := seen[f.Name]; !wired {
			t.Errorf("CLI flag --%s is registered in cmd/config.go "+
				"but missing from charts/nodehealth/templates/deployment.yaml", f.Name)
		}
	})

	// Verify default diagnostic-image validation against allowed-diagnostic-image-prefixes.
	testConfigFlagValidationContracts(t, cfg)
}

func testConfigFlagValidationContracts(t *testing.T, cfg managerConfig) {
	t.Helper()
	badCfg := cfg
	badCfg.diagnosticImage = "untrusted.io/evil/diag:latest"
	badCfg.allowedDiagnosticImagePrefixes = "registry.internal/nodehealth/,ghcr.io/scclabs/"
	if _, err := validateAndParseConfig(badCfg); err == nil {
		t.Fatalf("expected validateAndParseConfig to reject diagnostic-image violating allowed prefixes")
	}

	goodCfg := cfg
	goodCfg.diagnosticImage = "ghcr.io/scclabs/nodehealth-diag:v1"
	goodCfg.allowedDiagnosticImagePrefixes = "registry.internal/nodehealth/,ghcr.io/scclabs/"
	parsed, err := validateAndParseConfig(goodCfg)
	if err != nil {
		t.Fatalf("expected validateAndParseConfig to accept allowed diagnostic-image, got: %v", err)
	}
	if len(parsed.allowedImagePrefixes) != 2 {
		t.Fatalf("expected 2 allowed image prefixes, got %d", len(parsed.allowedImagePrefixes))
	}

	// Verify diagnostic-cpu-limit and diagnostic-memory-limit validation.
	for _, invalid := range []string{"not-a-quantity", "-1", "-512Mi"} {
		badCPU := cfg
		badCPU.diagnosticCPULimit = invalid
		if _, err := validateAndParseConfig(badCPU); err == nil {
			t.Fatalf("expected validateAndParseConfig to reject diagnostic-cpu-limit=%q", invalid)
		}
		badMem := cfg
		badMem.diagnosticMemoryLimit = invalid
		if _, err := validateAndParseConfig(badMem); err == nil {
			t.Fatalf("expected validateAndParseConfig to reject diagnostic-memory-limit=%q", invalid)
		}
	}
	for _, validCPU := range []string{"", "0", "2", "500m"} {
		okCfg := cfg
		okCfg.diagnosticCPULimit = validCPU
		if _, err := validateAndParseConfig(okCfg); err != nil {
			t.Fatalf("expected validateAndParseConfig to accept cpu limit=%q, got: %v", validCPU, err)
		}
	}
	for _, validMem := range []string{"", "0", "512Mi", "2Gi"} {
		okCfg := cfg
		okCfg.diagnosticMemoryLimit = validMem
		if _, err := validateAndParseConfig(okCfg); err != nil {
			t.Fatalf("expected validateAndParseConfig to accept memory limit=%q, got: %v", validMem, err)
		}
	}

	// Verify diagnostic-runtime-class-name validation.
	for _, invalid := range []string{"NVIDIA", "bad_runtime", "bad/runtime"} {
		badRC := cfg
		badRC.diagnosticRuntimeClassName = invalid
		if _, err := validateAndParseConfig(badRC); err == nil {
			t.Fatalf("expected validateAndParseConfig to reject diagnostic-runtime-class-name=%q", invalid)
		}
	}
	for _, valid := range []string{"", "nvidia", "nvidia.cdi"} {
		okRC := cfg
		okRC.diagnosticRuntimeClassName = valid
		if _, err := validateAndParseConfig(okRC); err != nil {
			t.Fatalf("expected validateAndParseConfig to accept diagnostic-runtime-class-name=%q, got: %v", valid, err)
		}
	}

	// Verify resource ceiling and runAsUser flag validation.
	badCeiling := cfg
	badCeiling.diagnosticMaxMemoryLimit = "-1Gi"
	if _, err := validateAndParseConfig(badCeiling); err == nil {
		t.Fatal("expected validateAndParseConfig to reject negative diagnostic-max-memory-limit")
	}
	badUID := cfg
	badUID.diagnosticRunAsUser = -1
	if _, err := validateAndParseConfig(badUID); err == nil {
		t.Fatal("expected validateAndParseConfig to reject negative diagnostic-run-as-user")
	}

	// Verify boundary-safe image prefix matching rejects subdomain/repo confusion.
	confuseCfg := cfg
	confuseCfg.diagnosticImage = "ghcr.io/scclabs-evil/diag:v1"
	confuseCfg.allowedDiagnosticImagePrefixes = "ghcr.io/scclabs"
	if _, err := validateAndParseConfig(confuseCfg); err == nil {
		t.Fatalf("expected validateAndParseConfig to reject prefix-confusion image %q", confuseCfg.diagnosticImage)
	}

	// Verify duplicate taint keys and negative durations are rejected at startup.
	dupTaintCfg := cfg
	dupTaintCfg.suspectedTaintKey = dupTaintCfg.unhealthyTaintKey
	if _, err := validateAndParseConfig(dupTaintCfg); err == nil {
		t.Fatal("expected validateAndParseConfig to reject identical unhealthy and suspected taint keys")
	}
	negTTLCfg := cfg
	negTTLCfg.reportTTL = -1
	if _, err := validateAndParseConfig(negTTLCfg); err == nil {
		t.Fatal("expected validateAndParseConfig to reject negative report-ttl")
	}

	if cfg.requireDistinctNamespaces {
		t.Fatal("expected --require-distinct-namespaces default to be false")
	}

	// Verify shard-id and shard-count validation.
	for _, sc := range []struct {
		id, count int
	}{
		{0, 0},
		{-1, 2},
		{2, 2},
	} {
		badShard := cfg
		badShard.shardID = sc.id
		badShard.shardCount = sc.count
		if _, err := validateAndParseConfig(badShard); err == nil {
			t.Fatalf("expected validateAndParseConfig to reject shard-id=%d shard-count=%d", sc.id, sc.count)
		}
	}
}

func TestSuspectedBudgetFlagValidation(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	if cfg.maxSuspectedPercent != -1 || cfg.maxSuspectedMin != 0 {
		t.Fatalf("expected default max-suspected-percent=-1 max-suspected-min=0, got (%d, %d)",
			cfg.maxSuspectedPercent, cfg.maxSuspectedMin)
	}

	for _, tc := range []struct {
		name     string
		unhPct   int
		susPct   int
		susMin   int
		wantFail bool
	}{
		{"disabled default", 5, -1, 0, false},
		{"valid percentage sub-cap", 10, 5, 0, false},
		{"valid fixed suspected cap", 10, 0, 2, false},
		{"valid freeze suspected", 10, 0, 0, false},
		{"valid explicit 100 share", 10, 100, 0, false},
		{"valid fixed total with pct suspected", 0, 5, 1, false},
		{"invalid negative pct below -1", 10, -2, 0, true},
		{"invalid pct over 100", 10, 101, 0, true},
		{"invalid negative suspected min", 10, 5, -1, true},
		{"invalid suspected min without pct", 10, -1, 2, true},
		{"invalid suspected pct exceeding total pct", 10, 20, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg
			c.maxUnhealthyPercent = tc.unhPct
			c.maxSuspectedPercent = tc.susPct
			c.maxSuspectedMin = tc.susMin
			_, err := validateAndParseConfig(c)
			if tc.wantFail && err == nil {
				t.Fatalf("expected error for (%d, %d, %d), got nil", tc.unhPct, tc.susPct, tc.susMin)
			}
			if !tc.wantFail && err != nil {
				t.Fatalf("unexpected error for (%d, %d, %d): %v", tc.unhPct, tc.susPct, tc.susMin, err)
			}
		})
	}
}

func TestAllowedDiagnosticHostPathPrefixValidation(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	for _, invalidHP := range []string{"/", "mnt/diag", "/mnt/../etc", "/mnt//diag"} {
		badHP := cfg
		badHP.allowedDiagnosticHostPathPrefixes = invalidHP
		if _, err := validateAndParseConfig(badHP); err == nil {
			t.Fatalf("expected validateAndParseConfig to reject allowed-diagnostic-hostpath-prefixes=%q", invalidHP)
		}
	}
	goodHP := cfg
	goodHP.allowedDiagnosticHostPathPrefixes = "/mnt/diag,/var/lib/bench/"
	parsedHP, err := validateAndParseConfig(goodHP)
	if err != nil {
		t.Fatalf("expected validateAndParseConfig to accept valid hostPath prefixes, got: %v", err)
	}
	if len(parsedHP.allowedHostPathPrefixes) != 2 {
		t.Fatalf("expected 2 allowed hostPath prefixes, got %d", len(parsedHP.allowedHostPathPrefixes))
	}
}

func TestEventBridgeFlagValidation(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	badStartTimeout := cfg
	badStartTimeout.diagnosticStartTimeoutSeconds = -1
	if _, err := validateAndParseConfig(badStartTimeout); err == nil {
		t.Fatal("expected validateAndParseConfig to reject negative diagnostic-start-timeout-seconds")
	}
	badPullGrace := cfg
	badPullGrace.diagnosticImagePullGraceSeconds = 3601
	if _, err := validateAndParseConfig(badPullGrace); err == nil {
		t.Fatal("expected validateAndParseConfig to reject diagnostic-image-pull-grace-seconds > 3600")
	}

	badAgeCfg := cfg
	badAgeCfg.eventBridgeMaxAge = -1
	if _, err := validateAndParseConfig(badAgeCfg); err == nil {
		t.Fatal("expected validateAndParseConfig to reject negative event-bridge-max-age")
	}
	badNSCfg := cfg
	badNSCfg.eventBridgeAllowedNamespaces = "ml,INVALID_NS"
	if _, err := validateAndParseConfig(badNSCfg); err == nil {
		t.Fatal("expected validateAndParseConfig to reject invalid event-bridge-allowed-namespaces entry")
	}
	goodBridgeCfg := cfg
	goodBridgeCfg.eventBridgeAllowedNamespaces = "ml,training-prod"
	if _, err := validateAndParseConfig(goodBridgeCfg); err != nil {
		t.Fatalf("expected validateAndParseConfig to accept valid event-bridge-allowed-namespaces, got: %v", err)
	}
	if cfg.eventBridgeAllowedControllers != "training,training-enhancer" {
		t.Fatalf("default event-bridge-allowed-controllers = %q, want training,training-enhancer",
			cfg.eventBridgeAllowedControllers)
	}
	got := splitList(cfg.eventBridgeAllowedControllers)
	if len(got) != 2 || got[0] != "training" || got[1] != "training-enhancer" {
		t.Fatalf("splitList(default allowed controllers) = %v, want [training training-enhancer]", got)
	}
}

func TestBuildManagerOptionsScopedPodCacheAndLeaderID(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	cfg.enableDrain = true
	cfg.leaderElectionID = "custom-lock.scclabs.dev"
	cfg.diagnosticNamespace = "custom-diag-ns"
	cfg.shardSelectorStr = "topology.kubernetes.io/zone=az-a"
	cfg.shardID = 2
	cfg.shardCount = 4
	cfg.metricsCertDir = "/etc/nodehealth/metrics-certs"

	parsed, err := validateAndParseConfig(cfg)
	if err != nil {
		t.Fatalf("validateAndParseConfig: %v", err)
	}
	if parsed.shardSel == nil || !parsed.shardSel.Matches(labels.Set{"topology.kubernetes.io/zone": "az-a"}) {
		t.Fatalf("expected shard selector parsed, got %v", parsed.shardSel)
	}

	opts := buildManagerOptions(cfg, parsed.shardSel, parsed.shard)
	if opts.LeaderElectionID != "custom-lock.scclabs.dev-shard-2" {
		t.Fatalf("expected LeaderElectionID=%q, got %q", "custom-lock.scclabs.dev-shard-2", opts.LeaderElectionID)
	}
	if opts.GracefulShutdownTimeout == nil || *opts.GracefulShutdownTimeout <= 0 {
		t.Fatalf("expected positive GracefulShutdownTimeout, got %v", opts.GracefulShutdownTimeout)
	}
	if opts.Metrics.CertDir != "/etc/nodehealth/metrics-certs" {
		t.Fatalf("expected Metrics.CertDir=/etc/nodehealth/metrics-certs, got %q", opts.Metrics.CertDir)
	}

	var nodeCfg *cache.ByObject
	var podCfg *cache.ByObject
	var eventCfg *cache.ByObject
	for obj, byObj := range opts.Cache.ByObject {
		switch obj.(type) {
		case *corev1.Node:
			c := byObj
			nodeCfg = &c
		case *corev1.Pod:
			c := byObj
			podCfg = &c
		case *eventsv1.Event:
			c := byObj
			eventCfg = &c
		}
	}
	if nodeCfg == nil || nodeCfg.Label == nil ||
		!nodeCfg.Label.Matches(labels.Set{"topology.kubernetes.io/zone": "az-a"}) {
		t.Fatalf("expected Node cache to apply shard selector label filter, got %+v", nodeCfg)
	}
	if podCfg == nil {
		t.Fatalf("expected Pod cache configuration in Cache.ByObject")
	}
	if _, ok := podCfg.Namespaces["custom-diag-ns"]; !ok || len(podCfg.Namespaces) != 1 {
		t.Fatalf("expected Pod cache strictly scoped to diagnosticNamespace even when enableDrain=true, got %+v",
			podCfg.Namespaces)
	}
	if podCfg.Label == nil || podCfg.Label.Empty() {
		t.Fatalf("expected Pod cache to retain managed-by label selector even when enableDrain=true")
	}
	if eventCfg == nil || eventCfg.Field == nil ||
		eventCfg.Field.String() != "reason="+nodehealth.SuspectedNodeFaultEventReason {
		t.Fatalf("expected Event cache FieldSelector reason=%s when enableEventBridge=true, got %+v",
			nodehealth.SuspectedNodeFaultEventReason, eventCfg)
	}

	disabledCfg := cfg
	disabledCfg.enableEventBridge = false
	disabledOpts := buildManagerOptions(disabledCfg, parsed.shardSel, parsed.shard)
	for obj := range disabledOpts.Cache.ByObject {
		if _, isEvent := obj.(*eventsv1.Event); isEvent {
			t.Fatal("expected Event cache to be omitted when enableEventBridge=false")
		}
	}
}

func TestBuildManagerOptionsFailoverPodCacheAndWebhook(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	cfg.enableFailover = true
	cfg.enableFailoverWebhook = true
	parsed, err := validateAndParseConfig(cfg)
	if err != nil {
		t.Fatalf("validateAndParseConfig: %v", err)
	}

	failoverOpts := buildManagerOptions(cfg, parsed.shardSel, parsed.shard)
	if failoverOpts.WebhookServer == nil {
		t.Fatal("expected WebhookServer configured when enableFailoverWebhook=true")
	}
	for obj, byObj := range failoverOpts.Cache.ByObject {
		if _, isPod := obj.(*corev1.Pod); isPod {
			if len(byObj.Namespaces) != 0 || byObj.Label != nil {
				t.Fatalf("expected cluster-wide Pod cache with compact transform when enableFailover=true, got %+v", byObj)
			}
			if byObj.Transform == nil {
				t.Fatal("expected failover Pod cache transform configured")
			}
		}
	}
}

func TestFailoverFlagValidation(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	badDupStandby := cfg
	badDupStandby.standbyTaintKey = badDupStandby.unhealthyTaintKey
	if _, err := validateAndParseConfig(badDupStandby); err == nil {
		t.Fatal("expected error when standby-taint-key equals unhealthy-taint-key")
	}
	badDupReserved := cfg
	badDupReserved.reservedTaintKey = badDupReserved.standbyTaintKey
	if _, err := validateAndParseConfig(badDupReserved); err == nil {
		t.Fatal("expected error when reserved-taint-key equals standby-taint-key")
	}
	badTTL := cfg
	badTTL.failoverReservationTTL = 0
	if _, err := validateAndParseConfig(badTTL); err == nil {
		t.Fatal("expected error for zero failover-reservation-ttl")
	}
	badTarget := cfg
	badTarget.failoverStandbyTargetPerTopo = 101
	if _, err := validateAndParseConfig(badTarget); err == nil {
		t.Fatal("expected error for failover-standby-target-per-topology > 100")
	}
	badPort := cfg
	badPort.enableFailoverWebhook = true
	badPort.failoverWebhookPort = 0
	if _, err := validateAndParseConfig(badPort); err == nil {
		t.Fatal("expected error for invalid failover-webhook-port when webhook enabled")
	}
	badCertDir := cfg
	badCertDir.enableFailoverWebhook = true
	badCertDir.failoverWebhookCertDir = ""
	if _, err := validateAndParseConfig(badCertDir); err == nil {
		t.Fatal("expected error for empty failover-webhook-cert-dir when webhook enabled")
	}
	badTaintKey := cfg
	badTaintKey.unhealthyTaintKey = "invalid taint key!"
	if _, err := validateAndParseConfig(badTaintKey); err == nil {
		t.Fatal("expected error for invalid unhealthy-taint-key")
	}
	exceedCPU := cfg
	exceedCPU.diagnosticCPULimit = "32"
	exceedCPU.diagnosticMaxCPULimit = "16"
	if _, err := validateAndParseConfig(exceedCPU); err == nil {
		t.Fatal("expected error when diagnostic-cpu-limit exceeds diagnostic-max-cpu-limit")
	}
	exceedMem := cfg
	exceedMem.diagnosticMemoryLimit = "64Gi"
	exceedMem.diagnosticMaxMemoryLimit = "32Gi"
	if _, err := validateAndParseConfig(exceedMem); err == nil {
		t.Fatal("expected error when diagnostic-memory-limit exceeds diagnostic-max-memory-limit")
	}
	badWhFmt := cfg
	badWhFmt.webhookFormat = "invalid-im"
	if _, err := validateAndParseConfig(badWhFmt); err == nil {
		t.Fatal("expected error for unsupported webhook-format")
	}
	conflictWhURL := cfg
	conflictWhURL.webhookURL = "https://hooks.example.com/events"
	conflictWhURL.webhookURLFile = "/etc/nodehealth/webhook-url/url"
	if _, err := validateAndParseConfig(conflictWhURL); err == nil {
		t.Fatal("expected error when both webhook-url and webhook-url-file are set")
	}
	feishuCfg := cfg
	feishuCfg.webhookFormat = "feishu"
	if parsed, err := validateAndParseConfig(feishuCfg); err != nil || parsed.webhookFormat != "feishu" {
		t.Fatalf("expected webhook-format=feishu parsed cleanly, got (%v, %v)", parsed.webhookFormat, err)
	}

	unknownEvents := cfg
	unknownEvents.webhookEvents = "NodeQuarantined,NodeRecoverd"
	if _, err := validateAndParseConfig(unknownEvents); err == nil {
		t.Fatal("expected error for unknown webhook-events entry")
	} else if !strings.Contains(err.Error(), "NodeRecoverd") {
		t.Fatalf("expected error to name the unknown event, got %v", err)
	}
	knownEvents := cfg
	knownEvents.webhookEvents = "NodeQuarantined,NodeSuspected"
	if _, err := validateAndParseConfig(knownEvents); err != nil {
		t.Fatalf("expected valid webhook-events accepted, got %v", err)
	}

	badRetry := cfg
	badRetry.webhookMaxAttempts = 0
	if _, err := validateAndParseConfig(badRetry); err == nil {
		t.Fatal("expected error for webhook-max-attempts=0")
	}
	badBackoff := cfg
	badBackoff.webhookInitialBackoff = 0
	if _, err := validateAndParseConfig(badBackoff); err == nil {
		t.Fatal("expected error for webhook-initial-backoff=0")
	}
	badCooldown := cfg
	badCooldown.webhookCircuitCooldown = 0
	if _, err := validateAndParseConfig(badCooldown); err == nil {
		t.Fatal("expected error for webhook-circuit-cooldown=0")
	}
	badThreshold := cfg
	badThreshold.webhookCircuitFailureThreshold = 0
	if _, err := validateAndParseConfig(badThreshold); err == nil {
		t.Fatal("expected error for webhook-circuit-failure-threshold=0")
	}
	badQueue := cfg
	badQueue.webhookQueueSize = 0
	if _, err := validateAndParseConfig(badQueue); err == nil {
		t.Fatal("expected error for webhook-queue-size=0")
	}
}

func extractContainerArgsBlock(content string) string {
	lines := strings.Split(content, "\n")
	var (
		inArgs    bool
		argsIdent int
		out       []string
	)
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inArgs {
			if trimmed == "args:" {
				inArgs = true
				argsIdent = len(line) - len(strings.TrimLeft(line, " "))
			}
			continue
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "{{") {
			out = append(out, line)
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent <= argsIdent && !strings.HasPrefix(trimmed, "-") {
			break
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

var metricNamePattern = regexp.MustCompile(`nodehealth_[a-z0-9_]+`)

func registeredMetricSet() map[string]struct{} {
	registered := metrics.RegisteredMetricNames()
	set := make(map[string]struct{}, len(registered))
	for _, name := range registered {
		set[name] = struct{}{}
	}
	return set
}

func extractPrometheusRuleExprs(content string) []string {
	lines := strings.Split(content, "\n")
	var (
		exprs      []string
		inBlock    bool
		exprIndent int
		blockLines []string
	)
	flushBlock := func() {
		if inBlock {
			exprs = append(exprs, strings.Join(blockLines, "\n"))
			inBlock = false
			blockLines = nil
		}
	}
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if inBlock {
			if trimmed == "" || indent > exprIndent {
				blockLines = append(blockLines, trimmed)
				continue
			}
			flushBlock()
		}
		if rest, ok := strings.CutPrefix(trimmed, "expr:"); ok {
			val := strings.TrimSpace(rest)
			if val == "" || val == "|" || val == "|-" || val == ">" || val == ">-" {
				inBlock = true
				exprIndent = indent
				blockLines = nil
			} else {
				exprs = append(exprs, val)
			}
		}
	}
	flushBlock()
	return exprs
}

func TestMetricsMatchPrometheusRules(t *testing.T) {
	rulePath := filepath.Join("..", "charts", "nodehealth", "templates", "prometheusrule.yaml")
	raw, err := os.ReadFile(rulePath)
	if err != nil {
		t.Fatalf("read %s: %v", rulePath, err)
	}

	exprs := extractPrometheusRuleExprs(string(raw))
	if len(exprs) == 0 {
		t.Fatalf("no expr: entries found in %s", rulePath)
	}

	registered := registeredMetricSet()
	seen := make(map[string]struct{})
	for _, expr := range exprs {
		for _, name := range metricNamePattern.FindAllString(expr, -1) {
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			if _, ok := registered[name]; !ok {
				t.Errorf("prometheusrule.yaml references unregistered metric %q in expr %q", name, expr)
			}
		}
	}
	if len(seen) == 0 {
		t.Fatalf("no nodehealth_* metrics found in %s expr: entries", rulePath)
	}
}

func TestMetricsMatchGrafanaDashboard(t *testing.T) {
	dashPath := filepath.Join("..", "charts", "nodehealth", "dashboards", "nodehealth-overview.json")
	raw, err := os.ReadFile(dashPath)
	if err != nil {
		t.Fatalf("read %s: %v", dashPath, err)
	}
	registered := registeredMetricSet()
	seen := make(map[string]struct{})
	for _, name := range metricNamePattern.FindAllString(string(raw), -1) {
		base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, "_bucket"), "_sum"), "_count")
		if _, dup := seen[base]; dup {
			continue
		}
		seen[base] = struct{}{}
		if _, ok := registered[base]; !ok {
			t.Errorf("nodehealth-overview.json references unregistered metric %q (raw %q)", base, name)
		}
	}
	if len(seen) == 0 {
		t.Fatalf("no nodehealth_* metrics found in %s", dashPath)
	}
}

func TestObservabilityDocMetricsMatchCode(t *testing.T) {
	docPath := filepath.Join("..", "docs", "observability.md")
	raw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read %s: %v", docPath, err)
	}

	registered := registeredMetricSet()
	documented := make(map[string]struct{})
	for _, name := range metricNamePattern.FindAllString(string(raw), -1) {
		documented[name] = struct{}{}
		if _, ok := registered[name]; !ok {
			t.Errorf("docs/observability.md documents unregistered metric %q", name)
		}
	}
	if len(documented) == 0 {
		t.Fatalf("no nodehealth_* metrics found in %s", docPath)
	}

	for _, name := range metrics.RegisteredMetricNames() {
		if _, ok := documented[name]; !ok {
			t.Errorf("registered metric %q is missing from docs/observability.md", name)
		}
	}
}

var (
	pinnedHelmVersionPattern = regexp.MustCompile(`--version\s+v?\d+\.\d+\.\d+`)
	markdownLinkPattern      = regexp.MustCompile(`\[[^]]+\]\(([^)]+)\)`)
)

func TestUserDocsNoPinnedHelmVersionAndValidLinks(t *testing.T) {
	docPaths := []string{
		filepath.Join("..", "README.md"),
		filepath.Join("..", "charts", "nodehealth", "README.md"),
		filepath.Join("..", "docs", "deployment.md"),
		filepath.Join("..", "docs", "crd-reference.md"),
		filepath.Join("..", "docs", "configuration.md"),
		filepath.Join("..", "docs", "security.md"),
		filepath.Join("..", "docs", "observability.md"),
		filepath.Join("..", "images", "nodehealth-diag", "README.md"),
	}

	for _, docPath := range docPaths {
		raw, err := os.ReadFile(docPath)
		if err != nil {
			t.Fatalf("read %s: %v", docPath, err)
		}
		content := string(raw)
		if m := pinnedHelmVersionPattern.FindString(content); m != "" {
			t.Errorf("%s contains pinned chart version %q", docPath, m)
		}
		for _, match := range markdownLinkPattern.FindAllStringSubmatch(content, -1) {
			target := strings.TrimSpace(match[1])
			if target == "" || strings.HasPrefix(target, "http://") ||
				strings.HasPrefix(target, "https://") || strings.HasPrefix(target, "#") {
				continue
			}
			relPath, _, _ := strings.Cut(target, "#")
			if relPath == "" {
				continue
			}
			resolved := filepath.Join(filepath.Dir(docPath), relPath)
			if _, err := os.Stat(resolved); err != nil {
				t.Errorf("%s has broken relative link %q (%s): %v", docPath, target, resolved, err)
			}
		}
	}
}

func TestHelmValuesNoDuplicatesAndDocumentedInChartREADME(t *testing.T) {
	valuesPath := filepath.Join("..", "charts", "nodehealth", "values.yaml")
	rawValues, err := os.ReadFile(valuesPath)
	if err != nil {
		t.Fatalf("read %s: %v", valuesPath, err)
	}
	readmePath := filepath.Join("..", "charts", "nodehealth", "README.md")
	rawReadme, err := os.ReadFile(readmePath)
	if err != nil {
		t.Fatalf("read %s: %v", readmePath, err)
	}
	readme := string(rawReadme)

	type scopeFrame struct {
		indent int
		key    string
	}
	var (
		stack        []scopeFrame
		seenByPath   = make(map[string]int)
		leafPaths    []string
		parentKeys   = make(map[string]struct{})
		inListIndent = -1
	)
	lines := strings.Split(string(rawValues), "\n")
	for lineIdx, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if strings.HasPrefix(trimmed, "-") {
			if inListIndent < 0 || indent < inListIndent {
				inListIndent = indent
			}
			continue
		}
		if inListIndent >= 0 {
			if indent > inListIndent {
				continue
			}
			inListIndent = -1
		}
		colon := strings.IndexByte(trimmed, ':')
		if colon <= 0 {
			continue
		}
		key := strings.TrimSpace(trimmed[:colon])
		if key == "" {
			continue
		}
		for len(stack) > 0 && stack[len(stack)-1].indent >= indent {
			stack = stack[:len(stack)-1]
		}
		parts := make([]string, 0, len(stack)+1)
		for _, f := range stack {
			parts = append(parts, f.key)
		}
		if len(parts) > 0 {
			parentKeys[strings.Join(parts, ".")] = struct{}{}
		}
		parts = append(parts, key)
		fullPath := strings.Join(parts, ".")
		if prevLine, dup := seenByPath[fullPath]; dup {
			t.Errorf("charts/nodehealth/values.yaml defines duplicate key %q (lines %d and %d)", fullPath, prevLine, lineIdx+1)
		}
		seenByPath[fullPath] = lineIdx + 1
		leafPaths = append(leafPaths, fullPath)
		stack = append(stack, scopeFrame{indent: indent, key: key})
	}

	// Subtrees documented at parent level in charts/nodehealth/README.md.
	parentDocumentedPrefixes := []string{"resources.", "metrics.grafanaDashboard.labels.", "stragglerDetector.resources."}
	for _, p := range leafPaths {
		if _, isParent := parentKeys[p]; isParent {
			continue
		}
		skip := false
		for _, pref := range parentDocumentedPrefixes {
			if strings.HasPrefix(p, pref) {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		if !strings.Contains(readme, "`"+p+"`") {
			t.Errorf("Helm value %q from values.yaml is missing from charts/nodehealth/README.md", p)
		}
	}
}

func TestCRDTypesDocumentedInReference(t *testing.T) {
	docPath := filepath.Join("..", "docs", "crd-reference.md")
	raw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read %s: %v", docPath, err)
	}
	doc := string(raw)

	crdTypes := []reflect.Type{
		reflect.TypeFor[nhv1alpha1.NodeReportSpec](),
		reflect.TypeFor[nhv1alpha1.NodeReportStatus](),
		reflect.TypeFor[nhv1alpha1.DiagnosticMetric](),
		reflect.TypeFor[nhv1alpha1.NodeHealthPolicySpec](),
		reflect.TypeFor[nhv1alpha1.ConditionPolicyRule](),
		reflect.TypeFor[nhv1alpha1.BudgetSpec](),
		reflect.TypeFor[nhv1alpha1.DomainCorrelationSpec](),
		reflect.TypeFor[nhv1alpha1.ExpectedAllocatableSpec](),
		reflect.TypeFor[nhv1alpha1.RemediationSpec](),
		reflect.TypeFor[nhv1alpha1.RemediationStep](),
		reflect.TypeFor[nhv1alpha1.AggregationSpec](),
		reflect.TypeFor[nhv1alpha1.CooldownSpec](),
		reflect.TypeFor[nhv1alpha1.DrainSpec](),
		reflect.TypeFor[nhv1alpha1.DiagnosticsSpec](),
		reflect.TypeFor[nhv1alpha1.DiagnosticProfile](),
		reflect.TypeFor[nhv1alpha1.MetricRule](),
		reflect.TypeFor[nhv1alpha1.FailoverSpec](),
		reflect.TypeFor[nhv1alpha1.NodeHealthPolicyStatus](),
	}
	for _, rt := range crdTypes {
		for field := range rt.Fields() {
			tag := field.Tag.Get("json")
			if tag == "" || tag == "-" {
				continue
			}
			jsonName, _, _ := strings.Cut(tag, ",")
			if jsonName == "" {
				continue
			}
			if !strings.Contains(doc, "`"+jsonName+"`") {
				t.Errorf("CRD field %s.%s (json:%q) is missing from docs/crd-reference.md", rt.Name(), field.Name, jsonName)
			}
		}
	}
}

func TestAuditH10L1_ConfigValidationHardening(t *testing.T) {
	base := managerConfig{
		unhealthyConditions:            "GPUXidError=True",
		unhealthyTaintKey:              nodehealth.DefaultUnhealthyTaintKey,
		suspectedTaintKey:              nodehealth.DefaultSuspectedTaintKey,
		standbyTaintKey:                nodehealth.DefaultStandbyTaintKey,
		reservedTaintKey:               nodehealth.DefaultReservedTaintKey,
		diagnosticNamespace:            "nodehealth-system",
		diagnosticCPULimit:             "2",
		diagnosticMemoryLimit:          "4Gi",
		diagnosticMaxCPULimit:          "16",
		diagnosticMaxMemoryLimit:       "32Gi",
		diagnosticMaxTmpSizeLimit:      "1Gi",
		diagnosticMaxShmSize:           "16Gi",
		maxUnhealthyPercent:            5,
		maxUnhealthyMin:                1,
		maxSuspectedPercent:            -1,
		minDistinctTasks:               2,
		aggregationWindow:              30 * time.Minute,
		drainTimeout:                   30 * time.Minute,
		webhookTimeout:                 5 * time.Second,
		webhookMaxAttempts:             3,
		webhookInitialBackoff:          time.Second,
		webhookCircuitFailureThreshold: 5,
		webhookCircuitCooldown:         30 * time.Second,
		webhookQueueSize:               256,
		failoverReservationTTL:         10 * time.Minute,
		failoverVictimRetention:        10 * time.Minute,
		maxConcurrentReconciles:        4,
		maxConcurrentDrains:            2,
		kubeAPIQPS:                     50,
		kubeAPIBurst:                   100,
		shardCount:                     1,
	}

	nanQPS := base
	nanQPS.kubeAPIQPS = math.NaN()
	if _, err := validateAndParseConfig(nanQPS); err == nil {
		t.Fatal("expected NaN kube-api-qps rejected")
	}
	infQPS := base
	infQPS.kubeAPIQPS = math.Inf(1)
	if _, err := validateAndParseConfig(infQPS); err == nil {
		t.Fatal("expected +Inf kube-api-qps rejected")
	}

	wsTaint := base
	wsTaint.unhealthyTaintKey = " scclabs.dev/node-unhealthy "
	if _, err := validateAndParseConfig(wsTaint); err == nil {
		t.Fatal("expected whitespace-padded taint key rejected")
	}

	wsNS := base
	wsNS.diagnosticNamespace = " nodehealth-system "
	if _, err := validateAndParseConfig(wsNS); err == nil {
		t.Fatal("expected whitespace-padded diagnostic-namespace rejected")
	}

	badAccel := base
	badAccel.diagnosticAcceleratorResource = "cpu"
	if _, err := validateAndParseConfig(badAccel); err == nil {
		t.Fatal("expected non-extended diagnostic-accelerator-resource=cpu rejected")
	}

	badExtraCPU := base
	badExtraCPU.diagnosticExtraResources = "cpu=64"
	if _, err := validateAndParseConfig(badExtraCPU); err == nil {
		t.Fatal("expected diagnostic-extra-resources cpu exceeding diagnostic-max-cpu-limit rejected")
	}
}
