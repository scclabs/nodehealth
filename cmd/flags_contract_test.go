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
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/scclabs/nodehealth/internal/metrics"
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

	// Verify default diagnostic-image validation against allowed-diagnostic-image-prefixes.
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
	for _, valid := range []string{"", "0", "2", "500m", "2Gi"} {
		okCfg := cfg
		okCfg.diagnosticCPULimit = valid
		okCfg.diagnosticMemoryLimit = valid
		if _, err := validateAndParseConfig(okCfg); err != nil {
			t.Fatalf("expected validateAndParseConfig to accept limit=%q, got: %v", valid, err)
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
}

func TestBuildManagerOptionsScopedPodCacheAndLeaderID(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	cfg.enableDrain = true
	cfg.leaderElectionID = "custom-lock.scclabs.dev"
	cfg.diagnosticNamespace = "custom-diag-ns"
	cfg.shardSelectorStr = "topology.kubernetes.io/zone=az-a"

	parsed, err := validateAndParseConfig(cfg)
	if err != nil {
		t.Fatalf("validateAndParseConfig: %v", err)
	}
	if parsed.shardSel == nil || !parsed.shardSel.Matches(labels.Set{"topology.kubernetes.io/zone": "az-a"}) {
		t.Fatalf("expected shard selector parsed, got %v", parsed.shardSel)
	}

	opts := buildManagerOptions(cfg, parsed.shardSel)
	if opts.LeaderElectionID != "custom-lock.scclabs.dev" {
		t.Fatalf("expected LeaderElectionID=%q, got %q", "custom-lock.scclabs.dev", opts.LeaderElectionID)
	}

	var nodeCfg *cache.ByObject
	var podCfg *cache.ByObject
	for obj, byObj := range opts.Cache.ByObject {
		switch obj.(type) {
		case *corev1.Node:
			c := byObj
			nodeCfg = &c
		case *corev1.Pod:
			c := byObj
			podCfg = &c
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
		filepath.Join("..", "docs", "crd-reference.md"),
		filepath.Join("..", "docs", "configuration.md"),
		filepath.Join("..", "docs", "security.md"),
		filepath.Join("..", "docs", "observability.md"),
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
