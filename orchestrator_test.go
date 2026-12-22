package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	testCoordID = "11111111-1111-4111-8111-111111111111"
	testCodexID = "22222222-2222-4222-8222-222222222222"
	testGemID   = "33333333-3333-4333-8333-333333333333"
)

func setupOrchestrator(t *testing.T, opts options) (*Orchestrator, string) {
	t.Helper()
	brain := t.TempDir()
	swarmDir := filepath.Join(brain, testCoordID, ".system_generated", "swarm")
	if err := os.MkdirAll(swarmDir, 0700); err != nil {
		t.Fatal(err)
	}
	members := obj{"title": "Test", "members": obj{
		"coordinator": obj{"conversation_id": testCoordID, "role": "coordinator", "phase": "RUNNING", "last_read_seq": 1},
		"codex":       obj{"conversation_id": testCodexID, "role": "worker", "phase": "RUNNING", "last_read_seq": 1},
		"gemini":      obj{"conversation_id": testGemID, "role": "worker", "phase": "RUNNING", "last_read_seq": 1},
	}}
	if err := os.WriteFile(filepath.Join(swarmDir, "members.json"), []byte(jsonString(members)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(swarmDir, "board.jsonl"), []byte(`{"seq":1,"agent":"coordinator","text":"@codex go","time":"2026-12-22 09:00:00","kind":"brief"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	t.Cleanup(func() { cancel(nil) })
	if opts.stallAfter == 0 {
		opts.stallAfter = time.Minute
	}
	if opts.codexModel == "" {
		opts.codexModel = "gpt-5.4"
	}
	o := NewOrchestrator(ctx, cancel, opts, brain, nil)
	o.HandleHook(ctx, HookEvent{Event: "SessionStart", ConversationID: testCoordID, ArtifactDir: filepath.Join(brain, testCoordID)})
	if err := o.board.Refresh(); err != nil {
		t.Fatal(err)
	}
	return o, swarmDir
}

func TestNativePreToolUsePassthroughAndRelayModelOverwrite(t *testing.T) {
	o, _ := setupOrchestrator(t, options{relayModel: "gemini-helium-low"})

	// Arbitrary non-swarm tools MUST return empty passthrough (hasBody=false).
	ev := HookEvent{Event: "PreToolUse", ConversationID: testGemID}
	ev.ToolCall.Name = "run_command"
	ev.ToolCall.Args = obj{"CommandLine": "ls"}
	if resp, has := o.HandleHook(t.Context(), ev); has || resp != nil {
		t.Fatalf("non-swarm PreToolUse must passthrough, got %v %v", resp, has)
	}

	// swarm(add, name="codex") gets --relay-model overwrite; gemini does not.
	addCodex := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	addCodex.ToolCall.Name = "swarm"
	addCodex.ToolCall.Args = obj{"action": "add", "name": "codex", "brief": "work"}
	resp, has := o.HandleHook(t.Context(), addCodex)
	if !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["model"] != "gemini-helium-low" {
		t.Fatalf("expected relay-model overwrite for codex, got %v %v", resp, has)
	}

	addGem := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	addGem.ToolCall.Name = "swarm"
	addGem.ToolCall.Args = obj{"action": "add", "name": "gemini", "brief": "work"}
	if resp, has := o.HandleHook(t.Context(), addGem); has || resp != nil {
		t.Fatalf("gemini add should passthrough, got %v %v", resp, has)
	}
}

func TestCodexRelayMultiPostAndDisobeyFallback(t *testing.T) {
	o, swarmDir := setupOrchestrator(t, options{maxTurns: 4, maxTools: 20})
	slot := o.getOrCreateCodexSlot("codex")

	// Simulate Codex turn queued 2 messages.
	slot.mu.Lock()
	slot.phase = phaseRelaying
	slot.outbox = []string{"@gemini msg 1", "@gemini msg 2"}
	slot.coveredSeq = 1
	slot.mu.Unlock()

	// PreToolUse denies non-post_message tools during relay.
	bad := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	bad.ToolCall.Name = "run_command"
	resp, has := o.HandleHook(t.Context(), bad)
	if !has || resp["decision"] != "deny" {
		t.Fatalf("expected deny on run_command during relay, got %v", resp)
	}

	// Post 1: PreToolUse overwrites text verbatim!
	postEv := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	postEv.ToolCall.Name = "post_message"
	postEv.ToolCall.Args = obj{"text": "hallucinated"}
	resp, has = o.HandleHook(t.Context(), postEv)
	if !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["text"] != "@gemini msg 1" {
		t.Fatalf("expected verbatim overwrite for msg 1, got %v", resp)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: postEv.ToolCall})

	// PostInvocation after post 1 does NOT terminate because msg 2 is still queued.
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected continuation for msg 2, got %v %v", resp, has)
	}

	// Next PreInvocation stays in relay mode (does NOT launch Codex) and prompts for msg 2.
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_RELAY") {
		t.Fatalf("expected relay prompt for msg 2, got %v", resp)
	}

	// Simulate relay LLM disobeying 3 times -> 2 force_continue retries, then visibly retain the unsent backlog.
	for attempt := 1; attempt <= 2; attempt++ {
		resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
		if !has || resp["terminationBehavior"] != "force_continue" {
			t.Fatalf("attempt %d: expected force_continue, got %v", attempt, resp)
		}
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "terminate" {
		t.Fatalf("attempt 3: expected fallback terminate, got %v", resp)
	}
	rawBoard, err := os.ReadFile(filepath.Join(swarmDir, "board.jsonl"))
	if err != nil || strings.Contains(string(rawBoard), "@gemini msg 2") || len(slot.outbox) != 1 || !slot.undelivered {
		t.Fatalf("unconfirmed relay must stay queued: %v %s", err, string(rawBoard))
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	resp, _ = o.HandleHook(t.Context(), postEv)
	if resp["overwrite"].(obj)["text"] != "@gemini msg 2" {
		t.Fatal(resp)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: postEv.ToolCall})
	if len(slot.outbox) != 0 {
		t.Fatal("confirmed retry still pending")
	}
}

func TestHookServerAuthAndZeroBytePassthrough(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "agy-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "front.sock")
	keyFile := filepath.Join(dir, "hook.key")
	key := randHex(16)
	sessionID := "sess-123"
	if err := writePrivateFile(keyFile, []byte(key+"\n")); err != nil {
		t.Fatal(err)
	}

	srv, err := startHookServer(sock, key, func(ctx context.Context, ev HookEvent) (obj, bool) {
		if ev.Event == "PreToolUse" && ev.ToolCall.Name == "read_file" {
			return nil, false // 204 passthrough!
		}
		return obj{"decision": "allow"}, true
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Unrelated session env => 0 bytes without error.
	t.Setenv(sessionEnvKey, "other-session")
	var out bytes.Buffer
	if err := runHookClient(sock, keyFile, sessionID, strings.NewReader(`{"hookEventName":"PreToolUse","toolCall":{"name":"post_message"}}`), &out); err != nil || out.Len() != 0 {
		t.Fatalf("unrelated session wrote %q err=%v", out.String(), err)
	}

	// Matching session + passthrough tool => 0 bytes stdout (critical for agy 1.5.18!).
	t.Setenv(sessionEnvKey, sessionID)
	out.Reset()
	if err := runHookClient(sock, keyFile, sessionID, strings.NewReader(`{"hookEventName":"PreToolUse","toolCall":{"name":"read_file"}}`), &out); err != nil || out.Len() != 0 {
		t.Fatalf("passthrough expected 0 bytes, got %q err=%v", out.String(), err)
	}

	// Matching session + allowed tool => JSON response.
	out.Reset()
	if err := runHookClient(sock, keyFile, sessionID, strings.NewReader(`{"hookEventName":"PreToolUse","toolCall":{"name":"post_message"}}`), &out); err != nil || !strings.Contains(out.String(), `"allow"`) {
		t.Fatalf("expected allow JSON, got %q err=%v", out.String(), err)
	}

	// Wrong key => rejected.
	badKey := filepath.Join(dir, "bad.key")
	_ = writePrivateFile(badKey, []byte("wrong\n"))
	out.Reset()
	if err := runHookClient(sock, badKey, sessionID, strings.NewReader(`{"hookEventName":"PreToolUse"}`), &out); err == nil {
		t.Fatal("expected auth rejection with wrong key")
	}
}

func TestGeminiOverlayPreservesUserConfigAndDoesNotTouchProject(t *testing.T) {
	realHome := t.TempDir()
	realCfg := filepath.Join(realHome, ".gemini", "config")
	if err := os.MkdirAll(filepath.Join(realCfg, "skills", "user-skill"), 0700); err != nil {
		t.Fatal(err)
	}
	userHooksPath := filepath.Join(realCfg, "hooks.json")
	userHooksContent := `{"user_ns":{"SessionStart":[]}}` + "\n"
	if err := os.WriteFile(userHooksPath, []byte(userHooksContent), 0600); err != nil {
		t.Fatal(err)
	}
	gemDir := filepath.Join(t.TempDir(), "gemini-overlay")
	if err := buildGeminiOverlay(realHome, gemDir, obj{"SessionStart": []obj{}}); err != nil {
		t.Fatal(err)
	}

	// Real user hooks.json must be byte-identical.
	gotUser, err := os.ReadFile(userHooksPath)
	if err != nil || string(gotUser) != userHooksContent {
		t.Fatalf("real user hooks.json was modified: %q", string(gotUser))
	}
	// Overlay hooks.json must contain BOTH user_ns and agy-codex-swarm.
	rawOverlay, err := os.ReadFile(filepath.Join(gemDir, "config", "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	var merged obj
	if err := json.Unmarshal(rawOverlay, &merged); err != nil {
		t.Fatal(err)
	}
	if merged["user_ns"] == nil || merged[hookNamespace] == nil {
		t.Fatalf("merged hooks missing expected namespaces: %v", merged)
	}
	// Skill must be embedded and antigravity-cli must be symlinked.
	if st, err := os.Lstat(filepath.Join(gemDir, "antigravity-cli")); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("antigravity-cli is not symlinked: %v", err)
	}
	if _, err := os.Stat(filepath.Join(gemDir, "config", "skills", "agy-codex-swarm", "SKILL.md")); err != nil {
		t.Fatalf("embedded skill missing: %v", err)
	}
}

func TestMonitorOwnershipAndTraceNoClobber(t *testing.T) {
	monPath := filepath.Join(t.TempDir(), "status.json")
	o, _ := setupOrchestrator(t, options{monitorFile: monPath, stallAfter: 10 * time.Millisecond})
	if err := o.StartMonitorFile(); err != nil {
		t.Fatal(err)
	}
	// Replacing monitor file externally stops future writes without clobbering replacement.
	if err := os.Rename(monPath, monPath+".old"); err != nil {
		t.Fatal(err)
	}
	if err := writePrivateFile(monPath, []byte("foreign")); err != nil {
		t.Fatal(err)
	}
	o.Close()
	got, err := os.ReadFile(monPath)
	if err != nil || string(got) != "foreign" {
		t.Fatalf("monitor overwrote foreign file: %q err=%v", string(got), err)
	}

	// Existing trace file must not be clobbered.
	tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
	if err := os.WriteFile(tracePath, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := launch(options{trace: tracePath}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist for existing trace, got %v", err)
	}
}

func TestDynamicPerWorkerModelAndMidSessionSwitch(t *testing.T) {
	o, swarmDir := setupOrchestrator(t, options{})

	// swarm(add, name="codex", model="gpt-6.3-astra:high") captures per-worker model
	// and clears agy's model arg so agy inherits its own model cleanly.
	addEv := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	addEv.ToolCall.Name = "swarm"
	addEv.ToolCall.Args = obj{"action": "add", "name": "codex", "model": "gpt-6.3-astra:high", "brief": "design"}
	resp, has := o.HandleHook(t.Context(), addEv)
	if !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["model"] != "" {
		t.Fatalf("expected cleared agy model overwrite, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCoordID, ToolCall: addEv.ToolCall})
	slot := o.getOrCreateCodexSlot("codex")
	if got := slot.client.ModelLabel(); got != "gpt-6.3-astra (high)" {
		t.Fatalf("worker model = %q, want %q", got, "gpt-6.3-astra (high)")
	}

	// Mid-session swarm(model, name="codex", model="gpt-6.2-sol:low") switches model & updates members.json.
	swEv := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	swEv.ToolCall.Name = "swarm"
	swEv.ToolCall.Args = obj{"action": "model", "name": "codex", "model": "gpt-6.2-sol:low"}
	resp, has = o.HandleHook(t.Context(), swEv)
	if !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["model"] != "" {
		t.Fatalf("expected model switch overwrite, got %v %v", resp, has)
	}
	if got := slot.client.ModelLabel(); got != "gpt-6.3-astra (high)" {
		t.Fatal("unconfirmed switch applied")
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCoordID, ToolCall: swEv.ToolCall})
	if got := slot.client.ModelLabel(); got != "gpt-6.2-sol (low)" {
		t.Fatalf("switched model = %q, want %q", got, "gpt-6.2-sol (low)")
	}
	raw, err := os.ReadFile(filepath.Join(swarmDir, "members.json"))
	if err != nil || !strings.Contains(string(raw), "gpt-6.2-sol (low)") {
		t.Fatalf("members.json did not reflect switched model: %v %s", err, string(raw))
	}

	// swarm(models) triggers live Codex model list injection on coordinator's next PreInvocation.
	o.mu.Lock()
	o.cachedModels = []CodexModelInfo{{ID: "gpt-6.3-astra", IsDefault: true, Efforts: []string{"low", "high"}}}
	o.modelsLoaded = true
	o.mu.Unlock()
	modelsEv := HookEvent{Event: "PostToolUse", ConversationID: testCoordID}
	modelsEv.ToolCall.Name = "swarm"
	modelsEv.ToolCall.Args = obj{"action": "models"}
	o.HandleHook(t.Context(), modelsEv)

	preResp, hasPre := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCoordID})
	if !hasPre || !strings.Contains(jsonString(preResp), "gpt-6.3-astra") {
		t.Fatalf("expected Codex models injected on PreInvocation after swarm(models), got %v %v", preResp, hasPre)
	}
}

func TestInstallAndUninstallPreservesUserHooks(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	cfgDir := filepath.Join(home, ".gemini", "config")
	if err := os.MkdirAll(cfgDir, 0700); err != nil {
		t.Fatal(err)
	}
	hooksPath := filepath.Join(cfgDir, "hooks.json")
	if err := os.WriteFile(hooksPath, []byte(`{"existing":{"SessionStart":[]}}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	fakeCodex := filepath.Join(t.TempDir(), "codex")
	if err := os.WriteFile(fakeCodex, []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}

	fakeAgy := filepath.Join(t.TempDir(), "agy")
	if err := os.WriteFile(fakeAgy, []byte("#!/bin/sh\necho 'gemini-helium-low  Gemini Helium (Low)'\n"), 0700); err != nil {
		t.Fatal(err)
	}

	if err := runInstall([]string{"--agy", fakeAgy, "--codex", fakeCodex, "--relay-model", "gemini-helium-low"}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(hooksPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc obj
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["existing"] == nil || doc[hookNamespace] == nil {
		t.Fatalf("install lost existing hooks or missing namespace: %v", doc)
	}
	cfg, err := loadInstalledConfig(home)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CodexBin != fakeCodex || cfg.RelayModel != "gemini-helium-low" || cfg.Sandbox != "" || cfg.CodexModel != "" {
		t.Fatalf("unexpected installed config: %+v", cfg)
	}

	if err := runUninstall(); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(hooksPath)
	if err != nil {
		t.Fatal(err)
	}
	doc = nil
	_ = json.Unmarshal(raw, &doc)
	if doc["existing"] == nil || doc[hookNamespace] != nil {
		t.Fatalf("uninstall did not cleanly remove only our namespace: %v", doc)
	}
	if _, err := os.Stat(filepath.Join(home, configFileRel)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("config file not removed on uninstall: %v", err)
	}
}

func TestCodexTwoStepRelayAndSwarmWaitPark(t *testing.T) {
	o, _ := setupOrchestrator(t, options{
		codex:   makeMockCodexScript(t, "wait_resume"),
		project: t.TempDir(),
	})
	defer o.Close()

	// Round 1: PreInvocation runs Codex turn 1 -> queues "@gemini round 1" -> phaseRelaying.
	resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID, InvocationNum: 0})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_RELAY") {
		t.Fatalf("expected relay prompt after Codex turn 1, got %v %v", resp, has)
	}
	slot := o.getOrCreateCodexSlot("codex")
	turnsBefore, _, _, _, _ := slot.client.Stats()
	if turnsBefore != 1 {
		t.Fatalf("expected 1 Codex turn, got %d", turnsBefore)
	}

	// Step 1 of two-step finish: post_message is overwritten verbatim and confirmed.
	postEv := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	postEv.ToolCall.ID = "call-post-1"
	postEv.ToolCall.Name = "post_message"
	postEv.ToolCall.Args = obj{"text": "relay"}
	resp, has = o.HandleHook(t.Context(), postEv)
	if !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["text"] != "@gemini round 1" {
		t.Fatalf("expected verbatim post overwrite, got %v %v", resp, has)
	}
	seedPost(t, o.board, "codex", "@gemini round 1")
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: postEv.ToolCall})

	// PostInvocation after clearing outbox MUST NOT terminate on post_message;
	// it must return passthrough and keep phaseParking for the swarm_wait step.
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID, InvocationNum: 0}); has || resp != nil {
		t.Fatalf("expected passthrough into parking invocation, got %v %v", resp, has)
	}
	slot.mu.Lock()
	gotPhase := slot.phase
	gotCovered := slot.coveredSeq
	slot.mu.Unlock()
	if gotPhase != phaseParking || gotCovered < 2 {
		t.Fatalf("expected phaseParking with coveredSeq>=2, got phase=%v covered=%d", gotPhase, gotCovered)
	}

	// Step 2 of two-step finish: next PreInvocation stays in phaseParking, does NOT
	// re-enter RunOrResumeTurn, and prompts for swarm_wait.
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID, InvocationNum: 1})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_PARK") || !strings.Contains(jsonString(resp), "swarm_wait") {
		t.Fatalf("expected swarm_wait park prompt, got %v %v", resp, has)
	}
	if _, _, _, _, waiting := slot.client.Stats(); !waiting {
		t.Fatal("parking PreInvocation unexpectedly resumed Codex before new mention")
	}

	// PreToolUse allows swarm_wait and overwrites since=coveredSeq, mentions_only=true.
	waitEv := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	waitEv.ToolCall.ID = "call-wait-1"
	waitEv.ToolCall.Name = "swarm_wait"
	waitEv.ToolCall.Args = obj{"since": 0, "mentions_only": false}
	resp, has = o.HandleHook(t.Context(), waitEv)
	if !has || resp["decision"] != "allow" {
		t.Fatalf("expected swarm_wait allow in phaseParking, got %v %v", resp, has)
	}
	ow := resp["overwrite"].(obj)
	if ow["since"] != gotCovered || ow["mentions_only"] != true {
		t.Fatalf("unexpected swarm_wait overwrite: %v (want since=%d mentions_only=true)", ow, gotCovered)
	}

	// PostToolUse(swarm_wait, error="") immediately advances phase to phaseIdle
	// so even if PostInvocation never fires (or agy's Stop hook blocks on a new mention),
	// the next PreInvocation will NOT skip RunOrResumeTurn.
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: waitEv.ToolCall})
	slot.mu.Lock()
	gotPhase = slot.phase
	slot.mu.Unlock()
	if gotPhase != phaseIdle {
		t.Fatalf("expected phaseIdle after PostToolUse(swarm_wait), got %v", gotPhase)
	}

	// PostInvocation after swarm_wait returns passthrough (lets agy's native wait-check hook finalize).
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID, InvocationNum: 1}); has || resp != nil {
		t.Fatalf("expected passthrough after swarm_wait, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "Stop", ConversationID: testCodexID, TerminationReason: "TERMINAL_CUSTOM_HOOK"})

	// Round 2: new mention arrives -> next PreInvocation resumes Codex cleanly (0 outbox -> direct park).
	seedPost(t, o.board, "gemini", "@codex round 2")
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID, InvocationNum: 0})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_PARK") {
		t.Fatalf("expected direct park prompt after 0-outbox Codex resume, got %v %v", resp, has)
	}
	if _, _, _, activeTurn, waiting := slot.client.Stats(); activeTurn || waiting {
		t.Fatalf("expected Codex turn 1 to have resumed and completed, got active=%v waiting=%v", activeTurn, waiting)
	}

	// Simulate PostToolUse(swarm_wait) WITHOUT PostInvocation -> still transitions to phaseIdle!
	waitEv2 := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	waitEv2.ToolCall.ID = "call-wait-2"
	waitEv2.ToolCall.Name = "swarm_wait"
	if resp, has := o.HandleHook(t.Context(), waitEv2); !has || resp["decision"] != "allow" {
		t.Fatalf("expected second swarm_wait allow, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: waitEv2.ToolCall})
	slot.mu.Lock()
	gotPhase = slot.phase
	slot.mu.Unlock()
	if gotPhase != phaseIdle {
		t.Fatalf("expected phaseIdle after PostToolUse(swarm_wait) without PostInvocation, got %v", gotPhase)
	}
}

func TestCodexParkTextOnlyDisobeyAndWaitErrorFallbacks(t *testing.T) {
	// 1. Plain-text "OK" reply (0 tool calls) during phaseParking cleanly returns to phaseIdle via passthrough.
	o, _ := setupOrchestrator(t, options{})
	slot := o.getOrCreateCodexSlot("codex")
	slot.mu.Lock()
	slot.enterParkingLocked()
	slot.coveredSeq = 3
	slot.mu.Unlock()

	resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_PARK") {
		t.Fatalf("expected park prompt, got %v %v", resp, has)
	}
	// Model replies "OK" with no tool calls -> PostInvocation returns passthrough & phaseIdle.
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected passthrough on zero-tool park reply, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("expected phaseIdle after zero-tool park reply, got %v", slot.phase)
	}
	slot.mu.Unlock()

	// 2. Denied tool during phaseParking retries with bounded cap instead of terminating on error step.
	slot.mu.Lock()
	slot.enterParkingLocked()
	slot.coveredSeq = 4
	slot.mu.Unlock()

	badTool := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	badTool.ToolCall.ID = "bad-1"
	badTool.ToolCall.Name = "read_board"

	// Attempt 1: denied -> PostInvocation force_continue -> next PreInvocation asks for swarm_wait or OK.
	if resp, has := o.HandleHook(t.Context(), badTool); !has || resp["decision"] != "deny" {
		t.Fatalf("expected deny for read_board in phaseParking, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "force_continue" {
		t.Fatalf("attempt 1 denied tool: expected force_continue, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_PARK") || !strings.Contains(jsonString(resp), "swarm_wait") {
		t.Fatalf("attempt 1 retry prompt unexpected: %v %v", resp, has)
	}

	// Attempt 2: denied again -> PostInvocation force_continue -> next PreInvocation falls back to text-only OK.
	if resp, has := o.HandleHook(t.Context(), badTool); !has || resp["decision"] != "deny" {
		t.Fatalf("expected deny on attempt 2, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "force_continue" {
		t.Fatalf("attempt 2 denied tool: expected force_continue, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "Reply with OK only") {
		t.Fatalf("attempt 2 retry prompt should demand text-only OK, got %v %v", resp, has)
	}

	// Attempt 3: denied a third time -> bounded safety valve terminates and resets phaseIdle.
	if resp, has := o.HandleHook(t.Context(), badTool); !has || resp["decision"] != "deny" {
		t.Fatalf("expected deny on attempt 3, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "terminate" {
		t.Fatalf("attempt 3 denied tool: expected bounded terminate, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("expected phaseIdle after bounded park terminate, got %v", slot.phase)
	}
	slot.mu.Unlock()

	// 3. Failed swarm_wait (PostToolUse error != "") keeps phaseParking, retries with text-only OK, then parks cleanly.
	slot.mu.Lock()
	slot.enterParkingLocked()
	slot.coveredSeq = 5
	slot.mu.Unlock()

	waitEv := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	waitEv.ToolCall.ID = "wait-err"
	waitEv.ToolCall.Name = "swarm_wait"
	if resp, has := o.HandleHook(t.Context(), waitEv); !has || resp["decision"] != "allow" {
		t.Fatalf("expected swarm_wait allow, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: waitEv.ToolCall, Error: "board busy"})
	slot.mu.Lock()
	if slot.phase != phaseParking {
		slot.mu.Unlock()
		t.Fatalf("failed swarm_wait must stay in phaseParking until retry, got %v", slot.phase)
	}
	slot.mu.Unlock()

	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "force_continue" {
		t.Fatalf("failed swarm_wait: expected force_continue, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "Reply with OK only") {
		t.Fatalf("expected text-only OK fallback after swarm_wait error, got %v %v", resp, has)
	}
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected passthrough after OK recovery, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("expected phaseIdle after OK recovery, got %v", slot.phase)
	}
	slot.mu.Unlock()
}

func TestCodexAllParkingEntryPointsAndStopReset(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	slot := o.getOrCreateCodexSlot("codex")

	// 1. ConsumeSteeredWake enters phaseParking, allows swarm_wait with coveredSeq, then returns to phaseIdle.
	seedPost(t, o.board, "gemini", "@codex steered msg")
	slot.client.mu.Lock()
	slot.client.markReadLocked(1)
	slot.client.markReadLocked(2)
	slot.client.steeredSeq = 2
	slot.client.steeredPending = 1
	slot.client.mu.Unlock()

	resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "Already handled mid-turn via steer.") || !strings.Contains(jsonString(resp), "swarm_wait") {
		t.Fatalf("expected steer park prompt, got %v %v", resp, has)
	}
	waitEv := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	waitEv.ToolCall.ID = "steer-wait"
	waitEv.ToolCall.Name = "swarm_wait"
	resp, has = o.HandleHook(t.Context(), waitEv)
	if !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["since"] != int64(2) {
		t.Fatalf("expected swarm_wait allow with since=2 after steer, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: waitEv.ToolCall})
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected passthrough after steer swarm_wait, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("expected phaseIdle after steer park, got %v", slot.phase)
	}
	slot.mu.Unlock()

	// 2a. awaitModelRequest timeout (live caller, ctx.Err() == nil) enters phaseParking while preserving outbox as undelivered.
	o.modelWaitTimeout = 20 * time.Millisecond
	o.mu.Lock()
	req := &modelRequest{name: "codex", action: "model", ready: make(chan struct{})}
	o.requests["pending-req"] = req
	o.mu.Unlock()
	slot.mu.Lock()
	slot.outbox = []string{"@gemini unsent"}
	slot.phase = phaseRelaying
	slot.mu.Unlock()

	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "Waiting for native swarm tool confirmation.") {
		t.Fatalf("expected awaitModelRequest timeout park prompt, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseParking || !slot.undelivered || len(slot.outbox) != 1 {
		slot.mu.Unlock()
		t.Fatalf("awaitModelRequest timeout must enter phaseParking and keep undelivered outbox: phase=%v undelivered=%v outbox=%v", slot.phase, slot.undelivered, slot.outbox)
	}
	slot.mu.Unlock()
	if resp, has := o.HandleHook(t.Context(), waitEv); !has || resp["decision"] != "allow" {
		t.Fatalf("expected swarm_wait allow after awaitModelRequest timeout, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: waitEv.ToolCall})

	// 2b. awaitModelRequest ctx cancel (hook disconnected) must NOT strand phaseParking while still preserving undelivered outbox.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	resp, has = o.HandleHook(canceledCtx, HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if has || resp != nil {
		t.Fatalf("canceled awaitModelRequest should return empty passthrough, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle || !slot.undelivered || len(slot.outbox) != 1 {
		slot.mu.Unlock()
		t.Fatalf("canceled awaitModelRequest must stay phaseIdle with undelivered outbox: phase=%v undelivered=%v outbox=%v", slot.phase, slot.undelivered, slot.outbox)
	}
	slot.mu.Unlock()

	// Clear pending model request and verify next wake retries the preserved undelivered post, then parks cleanly!
	o.mu.Lock()
	delete(o.requests, "pending-req")
	close(req.ready)
	o.mu.Unlock()

	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "SWARM_BRIDGE_RELAY") {
		t.Fatalf("expected relay retry for preserved undelivered post, got %v %v", resp, has)
	}
	postEv := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	postEv.ToolCall.ID = "retry-post"
	postEv.ToolCall.Name = "post_message"
	resp, has = o.HandleHook(t.Context(), postEv)
	if !has || resp["overwrite"].(obj)["text"] != "@gemini unsent" {
		t.Fatalf("expected unsent post verbatim overwrite, got %v %v", resp, has)
	}
	seedPost(t, o.board, "codex", "@gemini unsent")
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: postEv.ToolCall})
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected passthrough into park after undelivered retry, got %v %v", resp, has)
	}

	// 3. Unexpected Stop while in phaseParking resets phaseIdle so the next wake is never stranded.
	slot.mu.Lock()
	if slot.phase != phaseParking {
		slot.mu.Unlock()
		t.Fatalf("expected phaseParking before Stop, got %v", slot.phase)
	}
	slot.mu.Unlock()
	o.HandleHook(t.Context(), HookEvent{Event: "Stop", ConversationID: testCodexID, TerminationReason: "USER_CANCELED"})
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("Stop must reset phaseParking to phaseIdle, got %v", slot.phase)
	}
	slot.mu.Unlock()

	// 4. unavailableWorker emits text-only park prompt (no swarm_wait) since all tools are denied when disconnected.
	var out bytes.Buffer
	if err := unavailableWorker(HookEvent{Event: "PreInvocation", ConversationID: testCodexID}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Reply with OK only") || strings.Contains(out.String(), "swarm_wait") {
		t.Fatalf("unavailableWorker must request text-only OK park, got %s", out.String())
	}
}

func TestCodexCanceledPreInvocationRacesWithStopAndNextTurn(t *testing.T) {
	// Case A: Turn 1 PreInvocation is canceled while blocked in RunOrResumeTurn;
	// Stop runs before Turn 1 returns. Turn 1 must NOT leave phaseParking stranded
	// for the next @mention wake.
	o, _ := setupOrchestrator(t, options{
		codex:   makeMockCodexScript(t, "steer"), // stays mid-turn until canceled
		project: t.TempDir(),
	})
	defer o.Close()

	ctx1, cancel1 := context.WithCancel(t.Context())
	done1 := make(chan struct {
		resp obj
		has  bool
	}, 1)
	go func() {
		r, h := o.HandleHook(ctx1, HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
		done1 <- struct {
			resp obj
			has  bool
		}{r, h}
	}()

	slot := o.getOrCreateCodexSlot("codex")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, _, _, active, _ := slot.client.Stats()
		if active && slot.client.Cursor() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, _, _, active, _ := slot.client.Stats(); !active {
		t.Fatal("Codex turn 1 never became active")
	}

	// Simulate agy firing Stop while Turn 1 PreInvocation is unwinding from cancellation.
	o.HandleHook(t.Context(), HookEvent{Event: "Stop", ConversationID: testCodexID, TerminationReason: "USER_CANCELED"})
	cancel1()
	res1 := <-done1
	if res1.has || res1.resp != nil {
		t.Fatalf("canceled PreInvocation should return empty passthrough, got %v %v", res1.resp, res1.has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("canceled PreInvocation stranded phase=%v after Stop", slot.phase)
	}
	slot.mu.Unlock()

	// Case B: Turn 2 PreInvocation starts right after Stop while Turn 1 is still
	// holding client.runMu and exits with an unsent outbox post. Turn 1 must NOT
	// clobber Turn 2's phaseWorking, and Turn 1's outbox post must survive into Turn 2.
	o2, _ := setupOrchestrator(t, options{
		codex:   makeMockCodexScript(t, "steer"),
		project: t.TempDir(),
	})
	defer o2.Close()

	ctxA, cancelA := context.WithCancel(t.Context())
	doneA := make(chan struct{}, 1)
	go func() {
		o2.HandleHook(ctxA, HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
		doneA <- struct{}{}
	}()
	slot2 := o2.getOrCreateCodexSlot("codex")
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, _, _, active, _ := slot2.client.Stats()
		if active && slot2.client.Cursor() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Queue an outbox message inside Turn A before it unwinds.
	slot2.client.mu.Lock()
	slot2.client.outbox = append(slot2.client.outbox, "@gemini from-canceled-turn")
	slot2.client.mu.Unlock()

	// Stop invalidates Turn A's workGen; start Turn B immediately while Turn A still holds runMu.
	o2.HandleHook(t.Context(), HookEvent{Event: "Stop", ConversationID: testCodexID, TerminationReason: "USER_CANCELED"})
	ctxB, cancelB := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelB()
	doneB := make(chan struct {
		resp obj
		has  bool
	}, 1)
	go func() {
		r, h := o2.HandleHook(ctxB, HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
		doneB <- struct {
			resp obj
			has  bool
		}{r, h}
	}()

	// Wait until Turn B has registered its own workGen and phaseWorking.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		slot2.mu.Lock()
		ph, g := slot2.phase, slot2.workGen
		slot2.mu.Unlock()
		if ph == phaseWorking && g >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Cancel Turn A now: Turn A returns and must keep Turn B in phaseWorking and preserve Turn A's outbox!
	cancelA()
	<-doneA
	slot2.mu.Lock()
	if slot2.phase != phaseWorking || !slot2.undelivered || len(slot2.outbox) != 1 || slot2.outbox[0] != "@gemini from-canceled-turn" {
		slot2.mu.Unlock()
		t.Fatalf("Turn A clobbered Turn B or dropped outbox: phase=%v undelivered=%v outbox=%v", slot2.phase, slot2.undelivered, slot2.outbox)
	}
	slot2.mu.Unlock()

	// Complete Turn B via steer -> Turn B must enter phaseRelaying with BOTH Turn A's preserved post and Turn B's post!
	deadline = time.Now().Add(5 * time.Second)
	steered := false
	for time.Now().Before(deadline) {
		// The mock can still accept a steer for A until B's turn/start returns.
		turns, _, _, active, _ := slot2.client.Stats()
		if turns == 2 && active && slot2.client.Steer(2, "gemini", "@codex finish turn B") {
			steered = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !steered {
		t.Fatal("failed to steer Turn B")
	}
	resB := <-doneB
	if !resB.has || !strings.Contains(jsonString(resB.resp), "SWARM_BRIDGE_RELAY") {
		t.Fatalf("expected Turn B relay prompt, got %v %v", resB.resp, resB.has)
	}
	slot2.mu.Lock()
	if slot2.phase != phaseRelaying || slot2.undelivered || len(slot2.outbox) != 2 || slot2.outbox[0] != "@gemini from-canceled-turn" || slot2.outbox[1] != "@gemini received steer!" {
		slot2.mu.Unlock()
		t.Fatalf("Turn B lost preserved outbox or bad phase: phase=%v undelivered=%v outbox=%v", slot2.phase, slot2.undelivered, slot2.outbox)
	}
	slot2.mu.Unlock()
}

func TestCodexDuplicateSwarmWaitSerialParallelAndPartialFailure(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	slot := o.getOrCreateCodexSlot("codex")

	// 1. Serial duplicate [swarm_wait(w1, ok), swarm_wait(w2, ok)]: w2 must also be allowed (no ERROR step).
	slot.mu.Lock()
	slot.enterParkingLocked()
	slot.coveredSeq = 7
	slot.mu.Unlock()

	w1 := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	w1.ToolCall.ID = "w1"
	w1.ToolCall.Name = "swarm_wait"
	w2 := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	w2.ToolCall.ID = "w2"
	w2.ToolCall.Name = "swarm_wait"

	if resp, has := o.HandleHook(t.Context(), w1); !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["since"] != int64(7) {
		t.Fatalf("serial w1 denied: %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: w1.ToolCall})
	if resp, has := o.HandleHook(t.Context(), w2); !has || resp["decision"] != "allow" || resp["overwrite"].(obj)["since"] != int64(7) {
		t.Fatalf("serial w2 must be allowed idempotently, got %v %v", resp, has)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: w2.ToolCall})
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("serial duplicate swarm_wait expected passthrough, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle || slot.waitPending != 0 {
		slot.mu.Unlock()
		t.Fatalf("serial duplicate swarm_wait left phase=%v waitPending=%d", slot.phase, slot.waitPending)
	}
	slot.mu.Unlock()

	// 2. Parallel duplicate [w1, w2] where w2 succeeds FIRST and w1 FAILS second:
	// w1's error must NOT be dropped; PostInvocation must recover via text-only OK.
	slot.mu.Lock()
	slot.enterParkingLocked()
	slot.coveredSeq = 8
	slot.mu.Unlock()

	if resp, has := o.HandleHook(t.Context(), w1); !has || resp["decision"] != "allow" {
		t.Fatalf("parallel w1 denied: %v", resp)
	}
	if resp, has := o.HandleHook(t.Context(), w2); !has || resp["decision"] != "allow" {
		t.Fatalf("parallel w2 denied: %v", resp)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: w2.ToolCall})
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: w1.ToolCall, Error: "wait failed"})

	resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "force_continue" {
		t.Fatalf("parallel partial failure (ok then err) must force_continue to OK fallback, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "Reply with OK only") {
		t.Fatalf("expected text-only OK prompt after partial swarm_wait failure, got %v %v", resp, has)
	}
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected passthrough after OK recovery, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle {
		slot.mu.Unlock()
		t.Fatalf("expected phaseIdle after OK recovery, got %v", slot.phase)
	}
	slot.mu.Unlock()

	// 3. Parallel duplicate [w1, w2] where w1 FAILS first and w2 SUCCEEDS second:
	// w2's success must NOT mask w1's failure or skip OK recovery.
	slot.mu.Lock()
	slot.enterParkingLocked()
	slot.coveredSeq = 9
	slot.mu.Unlock()

	o.HandleHook(t.Context(), w1)
	o.HandleHook(t.Context(), w2)
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: w1.ToolCall, Error: "wait failed"})
	o.HandleHook(t.Context(), HookEvent{Event: "PostToolUse", ConversationID: testCodexID, ToolCall: w2.ToolCall})

	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "force_continue" {
		t.Fatalf("parallel partial failure (err then ok) must force_continue to OK fallback, got %v %v", resp, has)
	}
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	if !has || !strings.Contains(jsonString(resp), "Reply with OK only") {
		t.Fatalf("expected text-only OK prompt after err-then-ok swarm_wait, got %v %v", resp, has)
	}
	if resp, has := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID}); has || resp != nil {
		t.Fatalf("expected passthrough after OK recovery, got %v %v", resp, has)
	}
}

func TestCodexMidRelayWorkspaceFailureDoesNotLoop(t *testing.T) {
	parent, child := t.TempDir(), t.TempDir()
	o, swarmDir := setupOrchestrator(t, options{project: parent})
	raw, err := os.ReadFile(filepath.Join(swarmDir, "members.json"))
	if err != nil {
		t.Fatal(err)
	}
	// Configure an isolated branch workspace for codex, then pass a mismatched Cwd mid-relay.
	body := strings.Replace(string(raw), testCodexID+"\"", testCodexID+"\",\"workspace_mode\":\"branch\",\"workspace\":"+jsonString(child), 1)
	if err := os.WriteFile(filepath.Join(swarmDir, "members.json"), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if err := o.board.Refresh(); err != nil {
		t.Fatal(err)
	}
	slot := o.getOrCreateCodexSlot("codex")
	slot.mu.Lock()
	slot.phase = phaseRelaying
	slot.outbox = []string{"@gemini queued"}
	slot.mu.Unlock()

	// Trigger workspace/identity verification failure mid-relay by passing mismatched cwd.
	resp, has := o.HandleHook(t.Context(), HookEvent{
		Event:          "PreInvocation",
		ConversationID: testCodexID,
		Cwd:            t.TempDir(),
	})
	if !has || !strings.Contains(jsonString(resp), "Reply with OK only") {
		t.Fatalf("expected text-only park prompt on workspace failure, got %v %v", resp, has)
	}
	slot.mu.Lock()
	if slot.phase != phaseIdle || !slot.undelivered || len(slot.outbox) != 1 {
		slot.mu.Unlock()
		t.Fatalf("workspace failure mid-relay must reset phaseIdle and keep outbox undelivered: phase=%v undelivered=%v outbox=%v", slot.phase, slot.undelivered, slot.outbox)
	}
	slot.mu.Unlock()

	// PreToolUse remains fail-closed (denies even swarm_wait and post_message).
	for _, tool := range []string{"post_message", "swarm_wait", "run_command"} {
		ev := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
		ev.ToolCall.Name = tool
		if r, h := o.HandleHook(t.Context(), ev); !h || r["decision"] != "deny" {
			t.Fatalf("expected deny for %s after workspace failure, got %v %v", tool, r, h)
		}
	}

	// Model replies "OK" -> PostInvocation must terminate cleanly without force_continue conflict loop!
	resp, has = o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if !has || resp["terminationBehavior"] != "terminate" {
		t.Fatalf("expected clean terminate (no force_continue loop) after workspace failure, got %v %v", resp, has)
	}
}
