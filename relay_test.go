package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const sampleAgyModelsOutput = "\r⠋ Fetching available models...\r\x1b[0m" +
	"gemini-4-neon-high            Gemini Neon (High)\n" +
	"gemini-4-neon-xhigh           Gemini Neon (XHigh)\n" +
	"gemini-4-neon-low             Gemini Neon (Low)\n" +
	"gemini-4-carbon-low           Gemini Carbon (Low)\n" +
	"gemini-helium-high            Gemini Helium (High)\n" +
	"gemini-helium-low             Gemini Helium (Low)\n" +
	"gemini-4-hydrogen-low         Gemini Hydrogen (Low)\n" +
	"claude-opus-5-5-high          Claude Opus 5.5 (High)\n"

func TestParseAndPickCheapestAgyModel(t *testing.T) {
	models := parseAgyModelsOutput(sampleAgyModelsOutput)
	if len(models) != 8 {
		t.Fatalf("parsed %d models, want 8: %+v", len(models), models)
	}
	best, ok := pickCheapestRelayModel(models)
	if !ok || best.ID != "gemini-helium-low" {
		t.Fatalf("pickCheapestRelayModel = %+v %v, want gemini-helium-low", best, ok)
	}

	// Excluding gemini-helium-low drops to gemini-4-hydrogen-low.
	next, ok := pickCheapestRelayModel(models, "gemini-helium-low")
	if !ok || next.ID != "gemini-4-hydrogen-low" {
		t.Fatalf("next cheapest = %+v %v, want gemini-4-hydrogen-low", next, ok)
	}

	// Excluding BOTH cheap models MUST return false — NEVER pick Neon, Carbon, Helium-High, or Claude!
	if none, ok := pickCheapestRelayModel(models, "gemini-helium-low", "gemini-4-hydrogen-low"); ok {
		t.Fatalf("must NEVER auto-pick expensive model, got %+v", none)
	}

	// If gemini-helium-minimal becomes available in a future agy, it wins over -low.
	withMin := append([]AgyModelInfo{{ID: "gemini-helium-minimal", DisplayName: "Gemini Helium (Minimal)"}}, models...)
	best2, ok := pickCheapestRelayModel(withMin)
	if !ok || best2.ID != "gemini-helium-minimal" {
		t.Fatalf("expected gemini-helium-minimal first, got %+v %v", best2, ok)
	}
}

func TestResolveRelayModelFoolproofing(t *testing.T) {
	models := parseAgyModelsOutput(sampleAgyModelsOutput)

	// auto picks cheapest.
	id, autoPicked, err := resolveRelayModel("auto", models)
	if err != nil || !autoPicked || id != "gemini-helium-low" {
		t.Fatalf("auto: id=%q auto=%v err=%v", id, autoPicked, err)
	}

	// auto MUST fail loudly when only expensive models exist (never silently inherit!).
	expensiveOnly := []AgyModelInfo{
		{ID: "gemini-4-neon-xhigh", DisplayName: "Gemini Neon (XHigh)"},
		{ID: "gemini-4-neon-low", DisplayName: "Gemini Neon (Low)"},
		{ID: "gemini-4-carbon-low", DisplayName: "Gemini Carbon (Low)"},
		{ID: "claude-opus-5-5-high", DisplayName: "Claude Opus 5.5 (High)"},
	}
	if _, _, err := resolveRelayModel("auto", expensiveOnly); err == nil {
		t.Fatal("auto must fail loudly instead of silently inheriting when no cheap model exists")
	}

	// Explicit inherit / none / off opts in cleanly.
	for _, opt := range []string{"inherit", "none", "off"} {
		id, autoPicked, err = resolveRelayModel(opt, expensiveOnly)
		if err != nil || autoPicked || id != "" {
			t.Fatalf("%s: id=%q auto=%v err=%v", opt, id, autoPicked, err)
		}
	}

	// Display name resolves to canonical ID.
	id, autoPicked, err = resolveRelayModel("Gemini Hydrogen (Low)", models)
	if err != nil || autoPicked || id != "gemini-4-hydrogen-low" {
		t.Fatalf("display name: id=%q auto=%v err=%v", id, autoPicked, err)
	}

	// Invalid alias like flash_lite is rejected with actionable suggestions!
	if _, _, err := resolveRelayModel("flash_lite", models); err == nil || !strings.Contains(err.Error(), "gemini-helium-low") {
		t.Fatalf("expected error suggesting gemini-helium-low for flash_lite, got %v", err)
	}
}

func TestInstallAutoSelectsValidatesAndRefusesSilentDegrade(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakeCodex := filepath.Join(t.TempDir(), "codex")
	if err := os.WriteFile(fakeCodex, []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}
	fakeAgy := filepath.Join(t.TempDir(), "agy")
	script := "#!/bin/sh\ncat <<'EOF'\n" + sampleAgyModelsOutput + "EOF\n"
	if err := os.WriteFile(fakeAgy, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	brokenAgy := filepath.Join(t.TempDir(), "broken-agy")
	if err := os.WriteFile(brokenAgy, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}

	// Default auto install MUST fail loudly if `agy models` fails (no silent degrade to inherit!).
	if err := runInstall([]string{"--agy", brokenAgy, "--codex", fakeCodex}); err == nil {
		t.Fatal("expected install to fail loudly when agy models fails under auto mode")
	}

	// Invalid --relay-model fails fast at install time.
	if err := runInstall([]string{"--agy", fakeAgy, "--codex", fakeCodex, "--relay-model", "flash_lite"}); err == nil {
		t.Fatal("expected install to reject invalid relay model flash_lite")
	}

	// Default install auto-selects gemini-helium-low!
	if err := runInstall([]string{"--agy", fakeAgy, "--codex", fakeCodex}); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadInstalledConfig(home)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RelayModel != "gemini-helium-low" {
		t.Fatalf("auto-selected relay_model = %q, want gemini-helium-low", cfg.RelayModel)
	}
}

func TestRuntimeRelayFailoverCheapOnlyAndBlocksExpensiveFallback(t *testing.T) {
	o, _ := setupOrchestrator(t, options{relayModel: "gemini-helium-low"})
	o.queryAgyModelsFn = func(ctx context.Context, agyBin string) ([]AgyModelInfo, error) {
		return parseAgyModelsOutput(sampleAgyModelsOutput), nil
	}

	addEv := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	addEv.ToolCall.Name = "swarm"
	addEv.ToolCall.Args = obj{"action": "add", "name": "codex", "brief": "work"}

	// Step 1: initial attempt uses gemini-helium-low.
	resp, has := o.HandleHook(t.Context(), addEv)
	if !has || resp["overwrite"].(obj)["model"] != "gemini-helium-low" {
		t.Fatalf("expected gemini-helium-low, got %v", resp)
	}

	// Step 2: simulate gemini-helium-low failing -> automatically drops to next cheapest (gemini-4-hydrogen-low)!
	postErr1 := HookEvent{Event: "PostToolUse", ConversationID: testCoordID, Error: "unknown model: gemini-helium-low"}
	postErr1.ToolCall = addEv.ToolCall
	o.HandleHook(t.Context(), postErr1)

	pre1, hasPre1 := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCoordID})
	if !hasPre1 || !strings.Contains(jsonString(pre1), "gemini-4-hydrogen-low") {
		t.Fatalf("expected switch notice to gemini-4-hydrogen-low, got %v %v", pre1, hasPre1)
	}
	resp2, has2 := o.HandleHook(t.Context(), addEv)
	if !has2 || resp2["decision"] != "allow" || resp2["overwrite"].(obj)["model"] != "gemini-4-hydrogen-low" {
		t.Fatalf("expected automatic switch to gemini-4-hydrogen-low, got %v %v", resp2, has2)
	}

	// Step 3: simulate gemini-4-hydrogen-low ALSO failing -> NO more cheap models exist!
	// MUST block (decision="deny") and NEVER silently inherit Coordinator's expensive model!
	postErr2 := HookEvent{Event: "PostToolUse", ConversationID: testCoordID, Error: "unknown model: gemini-4-hydrogen-low"}
	postErr2.ToolCall = addEv.ToolCall
	o.HandleHook(t.Context(), postErr2)

	pre2, hasPre2 := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCoordID})
	if !hasPre2 || !strings.Contains(jsonString(pre2), "refusing to silently fall back") {
		t.Fatalf("expected explicit refusal notice, got %v %v", pre2, hasPre2)
	}
	resp3, has3 := o.HandleHook(t.Context(), addEv)
	if !has3 || resp3["decision"] != "deny" || !strings.Contains(resp3["reason"].(string), "refusing to silently fall back") {
		t.Fatalf("expected DENY instead of silent expensive fallback, got %v %v", resp3, has3)
	}
}
