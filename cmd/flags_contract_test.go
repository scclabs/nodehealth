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
	"sigs.k8s.io/controller-runtime/pkg/cache"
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
}

func TestBuildManagerOptionsScopedPodCacheAndLeaderID(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth", flag.ContinueOnError)
	var cfg managerConfig
	registerFlags(fs, &cfg)

	cfg.enableDrain = true
	cfg.leaderElectionID = "custom-lock.scclabs.dev"
	cfg.diagnosticNamespace = "custom-diag-ns"

	opts := buildManagerOptions(cfg)
	if opts.LeaderElectionID != "custom-lock.scclabs.dev" {
		t.Fatalf("expected LeaderElectionID=%q, got %q", "custom-lock.scclabs.dev", opts.LeaderElectionID)
	}

	var podCfg *cache.ByObject
	for obj, byObj := range opts.Cache.ByObject {
		if _, ok := obj.(*corev1.Pod); ok {
			c := byObj
			podCfg = &c
			break
		}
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
