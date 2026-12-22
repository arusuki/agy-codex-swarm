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
	agyModelRow = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._:/-]*)(?:\t+| {2,})(.+)$`)
)

// parseAgyModelsOutput parses `agy models` stdout, stripping spinner frames,
// ANSI escapes, and diagnostic log lines.
func parseAgyModelsOutput(raw string) []AgyModelInfo {
	var out []AgyModelInfo
	seen := map[string]bool{}
	for _, line := range strings.Split(raw, "\n") {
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
	if strings.TrimSpace(agyBin) == "" {
		agyBin = "agy"
	}
	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(qCtx, agyBin, "models")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("run %s models: %w", agyBin, err)
	}
	return parseAgyModelsOutput(string(out)), nil
}

// cheapestRelayPreference strictly lists only cheap, lowest-tier lightweight models.
// Heavy/frontier families (Neon, Carbon, Pro, Orchestrator, Claude) are never auto-selected.
var cheapestRelayPreference = []string{
	"gemini-helium-minimal",
	"gemini-helium-low",
	"gemini-4-hydrogen-minimal",
	"gemini-4-hydrogen-low",
	"gemini-3.1-flash-lite-preview",
	"gemini-2.5-flash-lite",
	"gemini-flash-lite",
}

// pickCheapestRelayModel strictly selects only from cheap lightweight tiers
// (Helium / Hydrogen / Flash-Lite / Flash minimal or low), excluding any failed IDs.
// It NEVER auto-selects expensive models (Neon, Carbon, Pro, Orchestrator, Claude).
func pickCheapestRelayModel(models []AgyModelInfo, exclude ...string) (AgyModelInfo, bool) {
	if len(models) == 0 {
		return AgyModelInfo{}, false
	}
	skip := make(map[string]bool, len(exclude))
	for _, ex := range exclude {
		if s := strings.ToLower(strings.TrimSpace(ex)); s != "" {
			skip[s] = true
		}
	}

	byID := make(map[string]AgyModelInfo, len(models))
	for _, m := range models {
		low := strings.ToLower(m.ID)
		if !skip[low] {
			byID[low] = m
		}
	}

	// 1. Exact known cheap model IDs in preference order.
	for _, want := range cheapestRelayPreference {
		if m, ok := byID[want]; ok {
			return m, true
		}
	}

	// 2. Strict pattern fallbacks within cheap families ONLY.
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
	}
	for _, match := range matchers {
		for _, m := range models {
			low := strings.ToLower(m.ID)
			if skip[low] || !strings.HasPrefix(low, "gemini-") || strings.Contains(low, "-pro-") || strings.Contains(low, "neon") || strings.Contains(low, "carbon") || strings.Contains(low, "orchestrator") {
				continue
			}
			if match(low) {
				return m, true
			}
		}
	}
	return AgyModelInfo{}, false
}

// resolveRelayModel validates an explicit --relay-model against live `agy models`
// or strictly auto-picks a cheap model when requested is "" or "auto".
// Never silently falls back to inheriting a potentially expensive primary model;
// the user must explicitly pass "inherit" / "none" / "off" to opt in.
func resolveRelayModel(requested string, models []AgyModelInfo) (resolvedID string, autoPicked bool, err error) {
	req := strings.TrimSpace(requested)
	switch strings.ToLower(req) {
	case "inherit", "none", "off":
		return "", false, nil
	case "", "auto":
		if m, ok := pickCheapestRelayModel(models); ok {
			return m.ID, true, nil
		}
		return "", false, fmt.Errorf("no cheap lightweight model found in `agy models`; refusing to silently inherit your primary model (pass --relay-model=inherit or an explicit model ID to opt in)")
	}

	if len(models) == 0 {
		return "", false, fmt.Errorf("cannot verify --relay-model %q because `agy models` returned no models (pass --relay-model=inherit to opt in without validation)", req)
	}
	for _, m := range models {
		if strings.EqualFold(m.ID, req) || strings.EqualFold(m.DisplayName, req) {
			return m.ID, false, nil
		}
	}

	var suggestions []string
	for _, m := range models {
		if _, ok := pickCheapestRelayModel([]AgyModelInfo{m}); ok {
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
