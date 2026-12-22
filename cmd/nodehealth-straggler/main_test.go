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
)

func TestHelmStragglerDeploymentFlagsMatchCLI(t *testing.T) {
	fs := flag.NewFlagSet("nodehealth-straggler", flag.ContinueOnError)
	var cfg stragglerConfig
	registerStragglerFlags(fs, &cfg)

	deployPath := filepath.Join("..", "..", "charts", "nodehealth", "templates", "straggler-deployment.yaml")
	raw, err := os.ReadFile(deployPath)
	if err != nil {
		t.Fatalf("read %s: %v", deployPath, err)
	}

	re := regexp.MustCompile(`--([a-z0-9-]+)`)
	matches := re.FindAllStringSubmatch(string(raw), -1)
	if len(matches) == 0 {
		t.Fatalf("no CLI flags found in %s", deployPath)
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
			t.Errorf("Helm straggler-deployment.yaml references unknown CLI flag --%s", name)
		}
	}

	binaryOnlyFlags := map[string]struct{}{
		"version": {},
	}
	fs.VisitAll(func(f *flag.Flag) {
		if _, skip := binaryOnlyFlags[f.Name]; skip {
			return
		}
		if _, wired := seen[f.Name]; !wired {
			t.Errorf("CLI flag --%s is registered in cmd/nodehealth-straggler/main.go "+
				"but missing from charts/nodehealth/templates/straggler-deployment.yaml", f.Name)
		}
	})
}
