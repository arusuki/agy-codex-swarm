package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const sampleAgyModelsOutput = "\r⠋ Fetching available models...\r\x1b[0m" +
	"gemini-4-neon-high            Gemini Neon (High)\n" +
	"gemini-4-neon-xhigh           Gemini Neon (XHigh)\n" +
	"gemini-4-carbon-low           Gemini Carbon (Low)\n" +
	"gemini-helium-high            Gemini Helium (High)\n" +
	"gemini-helium-low             Gemini Helium (Low)\n" +
	"gemini-4-hydrogen-low         Gemini Hydrogen (Low)\n" +
	"claude-opus-5-5-high          Claude Opus 5.5 (High)\n"

func TestParseAndPickCheapestAgyModel(t *testing.T) {
	models := parseAgyModelsOutput(sampleAgyModelsOutput)
	if len(models) != 7 {
		t.Fatalf("parsed %d models, want 7: %+v", len(models), models)
	}
	best, ok := pickCheapestRelayModel(models)
	if !ok || best.ID != "gemini-helium-low" {
		t.Fatalf("pickCheapestRelayModel = %+v %v, want gemini-helium-low", best, ok)
	}

	// If gemini-helium-minimal becomes available in a future agy, it wins over -low.
	withMin := append([]AgyModelInfo{{ID: "gemini-helium-minimal", DisplayName: "Gemini Helium (Minimal)"}}, models...)
	best2, ok := pickCheapestRelayModel(withMin)
	if !ok || best2.ID != "gemini-helium-minimal" {
		t.Fatalf("expected gemini-helium-minimal first, got %+v %v", best2, ok)
	}

	// Without Helium, Hydrogen Low wins over Carbon Low.
	noHelium := []AgyModelInfo{
		{ID: "gemini-4-neon-low", DisplayName: "Gemini Neon (Low)"},
		{ID: "gemini-4-carbon-low", DisplayName: "Gemini Carbon (Low)"},
		{ID: "gemini-4-hydrogen-low", DisplayName: "Gemini Hydrogen (Low)"},
	}
	best3, ok := pickCheapestRelayModel(noHelium)
	if !ok || best3.ID != "gemini-4-hydrogen-low" {
		t.Fatalf("expected gemini-4-hydrogen-low fallback, got %+v %v", best3, ok)
	}
}

func TestResolveRelayModelFoolproofing(t *testing.T) {
	models := parseAgyModelsOutput(sampleAgyModelsOutput)

	// auto picks cheapest.
	id, autoPicked, err := resolveRelayModel("auto", models)
	if err != nil || !autoPicked || id != "gemini-helium-low" {
		t.Fatalf("auto: id=%q auto=%v err=%v", id, autoPicked, err)
	}

	// inherit / none disables override.
	for _, opt := range []string{"inherit", "none", "off"} {
		id, autoPicked, err = resolveRelayModel(opt, models)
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

func TestInstallAutoSelectsAndValidatesRelayModel(t *testing.T) {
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

	// Invalid --relay-model fails fast at install time.
	if err := runInstall([]string{"--agy", fakeAgy, "--codex", fakeCodex, "--relay-model", "flash_lite"}); err == nil {
		t.Fatal("expected install to reject invalid relay model flash_lite")
	}

	// Default install auto-selects gemini-helium-low!
	if err := runInstall([]string{"--agy", fakeAgy, "--codex", fakeCodex}); err != nil {
		t.Fatal(err)
	}
	cfg := loadInstalledConfig(home)
	if cfg.RelayModel != "gemini-helium-low" {
		t.Fatalf("auto-selected relay_model = %q, want gemini-helium-low", cfg.RelayModel)
	}
}

func TestRuntimeRelayModelFallbackOnSwarmAddError(t *testing.T) {
	o, _ := setupOrchestrator(t, options{relayModel: "retired-model-id"})

	// Before error: PreToolUse injects retired-model-id.
	addEv := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	addEv.ToolCall.Name = "swarm"
	addEv.ToolCall.Args = obj{"action": "add", "name": "codex", "brief": "work"}
	resp, has := o.HandleHook(t.Context(), addEv)
	if !has || resp["overwrite"].(obj)["model"] != "retired-model-id" {
		t.Fatalf("expected initial relay model overwrite, got %v", resp)
	}

	// Simulate agy returning an error on PostToolUse for swarm(add).
	postErr := HookEvent{
		Event:          "PostToolUse",
		ConversationID: testCoordID,
		Error:          "unknown model: retired-model-id",
	}
	postErr.ToolCall = addEv.ToolCall
	o.HandleHook(t.Context(), postErr)

	// Next PreInvocation injects a clear fallback notice to coordinator.
	preResp, hasPre := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCoordID})
	if !hasPre || !strings.Contains(jsonString(preResp), "retired-model-id") {
		t.Fatalf("expected fallback notice on coordinator PreInvocation, got %v %v", preResp, hasPre)
	}

	// Subsequent retry of swarm(add, name="codex") now falls back cleanly (no bad overwrite)!
	if resp2, has2 := o.HandleHook(t.Context(), addEv); has2 || resp2 != nil {
		t.Fatalf("expected passthrough after relay fallback, got %v %v", resp2, has2)
	}
}
