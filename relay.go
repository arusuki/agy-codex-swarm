package main

import (
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

// AgyModelInfo represents one model line printed by `agy models`.
type AgyModelInfo struct {
	ID          string
	DisplayName string
}

var (
	ansiEscape  = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)
	agyModelRow = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._:/-]*)\s{2,}(.+)$`)
)

// parseAgyModelsOutput parses `agy models` stdout, stripping spinner frames,
// ANSI escapes, and diagnostic log lines.
func parseAgyModelsOutput(raw string) []AgyModelInfo {
	var out []AgyModelInfo
	seen := map[string]bool{}
	for _, line := range strings.Split(raw, "\n") {
		// Keep text after the last carriage return (strips spinner frames on the same line).
		if idx := strings.LastIndexByte(line, '\r'); idx >= 0 {
			line = line[idx+1:]
		}
		line = strings.TrimSpace(ansiEscape.ReplaceAllString(line, ""))
		if line == "" || strings.HasPrefix(line, "ERROR:") || strings.HasPrefix(line, "WARNING:") || strings.HasPrefix(line, "Fetching ") {
			continue
		}
		m := agyModelRow.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		id := strings.TrimSpace(m[1])
		disp := strings.TrimSpace(m[2])
		// Reject glog prefixes like "I1222" or "E1222".
		if len(id) == 5 && (id[0] == 'I' || id[0] == 'W' || id[0] == 'E' || id[0] == 'F') && isAllDigits(id[1:]) {
			continue
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, AgyModelInfo{ID: id, DisplayName: disp})
		}
	}
	return out
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// QueryAgyModels executes `<agyBin> models` and parses the live model catalog.
func QueryAgyModels(ctx context.Context, agyBin string) ([]AgyModelInfo, error) {
	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(qCtx, agyBin, "models")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("run %s models: %w", agyBin, err)
	}
	return parseAgyModelsOutput(string(out)), nil
}

// cheapestRelayPreference ranks the lightest, fastest, lowest-cost agy models first.
var cheapestRelayPreference = []string{
	"gemini-helium-minimal",
	"gemini-helium-low",
	"gemini-4-hydrogen-minimal",
	"gemini-4-hydrogen-low",
	"gemini-3.1-flash-lite-preview",
	"gemini-2.5-flash-lite",
	"gemini-flash-lite",
}

// pickCheapestRelayModel selects the cheapest/fastest available Gemini model
// suitable for the single-line `post_message("relay")` step.
func pickCheapestRelayModel(models []AgyModelInfo) (AgyModelInfo, bool) {
	if len(models) == 0 {
		return AgyModelInfo{}, false
	}
	byID := make(map[string]AgyModelInfo, len(models))
	for _, m := range models {
		byID[strings.ToLower(m.ID)] = m
	}
	// 1. Exact known cheapest model IDs in preference order.
	for _, want := range cheapestRelayPreference {
		if m, ok := byID[want]; ok {
			return m, true
		}
	}
	// 2. Pattern fallbacks for future Helium / Hydrogen / Flash-Lite / Flash low tiers.
	matchers := []func(id string) bool{
		func(id string) bool {
			return strings.Contains(id, "helium") && (strings.HasSuffix(id, "-minimal") || strings.HasSuffix(id, "-low"))
		},
		func(id string) bool {
			return strings.Contains(id, "hydrogen") && (strings.HasSuffix(id, "-minimal") || strings.HasSuffix(id, "-low"))
		},
		func(id string) bool {
			return strings.Contains(id, "flash-lite") || strings.Contains(id, "flash_lite")
		},
		func(id string) bool {
			return strings.Contains(id, "flash") && (strings.HasSuffix(id, "-minimal") || strings.HasSuffix(id, "-low"))
		},
		func(id string) bool {
			return strings.HasPrefix(id, "gemini-") && strings.HasSuffix(id, "-low") &&
				!strings.Contains(id, "neon") && !strings.Contains(id, "pro") && !strings.Contains(id, "orchestrator")
		},
		func(id string) bool {
			return strings.HasPrefix(id, "gemini-") && strings.HasSuffix(id, "-low")
		},
	}
	for _, match := range matchers {
		for _, m := range models {
			if match(strings.ToLower(m.ID)) {
				return m, true
			}
		}
	}
	return AgyModelInfo{}, false
}

// resolveRelayModel validates an explicit --relay-model against live `agy models`
// or auto-picks the cheapest available model when requested is "" or "auto".
// Passing "inherit", "none", or "off" explicitly disables relay model override.
func resolveRelayModel(requested string, models []AgyModelInfo) (resolvedID string, autoPicked bool, err error) {
	req := strings.TrimSpace(requested)
	switch strings.ToLower(req) {
	case "inherit", "none", "off":
		return "", false, nil
	case "", "auto":
		if m, ok := pickCheapestRelayModel(models); ok {
			return m.ID, true, nil
		}
		return "", false, nil
	}

	// Explicit model requested: validate against live catalog when available.
	if len(models) == 0 {
		return req, false, nil
	}
	for _, m := range models {
		if strings.EqualFold(m.ID, req) || strings.EqualFold(m.DisplayName, req) {
			return m.ID, false, nil
		}
	}

	var suggestions []string
	for _, m := range models {
		low := strings.ToLower(m.ID)
		if strings.Contains(low, "helium") && strings.HasSuffix(low, "-low") ||
			strings.Contains(low, "hydrogen") && strings.HasSuffix(low, "-low") ||
			strings.Contains(low, "flash") {
			suggestions = append(suggestions, m.ID)
		}
	}
	if len(suggestions) == 0 {
		for i := 0; i < len(models) && i < 4; i++ {
			suggestions = append(suggestions, models[i].ID)
		}
	}
	return "", false, fmt.Errorf("unknown agy relay model %q (available lightweight models: %s; run `agy models` to see all, or pass --relay-model=inherit)",
		req, strings.Join(suggestions, ", "))
}
