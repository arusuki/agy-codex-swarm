package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestContractNativeSwarm runs the real installed agy CLI against an in-process
// loopback Gemini stub to verify that agy's native /swarm file schemas
// (board.jsonl, members.json) and command-hook contract match our Go state machine.
// Run with: AGY_OFFLINE_BIN="$(command -v agy)" go test -race -count=1 -run TestContractNativeSwarm .
func TestContractNativeSwarm(t *testing.T) {
	agyBin := os.Getenv("AGY_OFFLINE_BIN")
	if agyBin == "" {
		t.Skip("set AGY_OFFLINE_BIN to the agy executable to run the native /swarm contract test")
	}
	agyBin, err := filepath.Abs(agyBin)
	if err != nil {
		t.Fatal(err)
	}

	rawTmp, err := os.MkdirTemp("/tmp", "agy-contract-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rawTmp) })
	tmp, err := realDir(rawTmp)
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(tmp, "home")
	cliDir := filepath.Join(home, ".gemini", "antigravity-cli")
	project := filepath.Join(tmp, "project")
	for _, d := range []string{cliDir, project} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}

	// Compile binary so _hook subcommand can run during the contract test.
	exe := filepath.Join(tmp, "agy-codex-swarm-test")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("build failed: %v\n%s", err, string(out))
	}

	var mu sync.Mutex
	coordStep := 0
	var seenHooks []string
	var coordCID string

	stubHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"models":[]}`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(r.URL.Path, "countTokens") {
			_, _ = io.WriteString(w, `{"totalTokens":10}`)
			return
		}
		var req struct {
			Tools []struct {
				FunctionDeclarations []struct{ Name string }
			}
		}
		_ = json.Unmarshal(body, &req)
		hasInvoke := false
		for _, g := range req.Tools {
			for _, d := range g.FunctionDeclarations {
				if d.Name == "invoke_subagent" {
					hasInvoke = true
				}
			}
		}
		var part obj
		if len(req.Tools) == 0 {
			part = obj{"text": "Contract Swarm"}
		} else if hasInvoke {
			mu.Lock()
			step := coordStep
			coordStep++
			mu.Unlock()
			switch step {
			case 0:
				part = obj{"functionCall": obj{"name": "swarm", "args": obj{"action": "add", "name": "codex", "brief": "Contract test brief"}}}
			default:
				part = obj{"text": "Contract complete."}
			}
		} else {
			part = obj{"functionCall": obj{"name": "post_message", "args": obj{"text": "relay"}}}
		}
		raw := jsonString(obj{"candidates": []obj{{"index": 0, "content": obj{"role": "model", "parts": []obj{part}}, "finishReason": "STOP"}}})
		if strings.Contains(r.URL.Path, "streamGenerateContent") {
			w.Header().Set("Content-Type", "text/event-stream")
			raw = "data: " + raw + "\n\n"
		}
		_, _ = io.WriteString(w, raw)
	})

	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: stubHandler}
	go srv.Serve(l)
	defer srv.Close()

	addr := l.Addr().String()
	settings := obj{
		"modelProvider": "gemini",
		"customModelsConfig": obj{
			"customModels": obj{
				"contract": obj{"modelName": "gemini-api://" + addr + "/models/contract", "label": "Contract"},
			},
		},
	}
	if err := os.WriteFile(filepath.Join(cliDir, "settings.json"), []byte(jsonString(settings)), 0600); err != nil {
		t.Fatal(err)
	}

	sock := filepath.Join(tmp, "hook.sock")
	keyFile := filepath.Join(tmp, "hook.key")
	key := randHex(16)
	sessionID := randHex(8)
	if err := writePrivateFile(keyFile, []byte(key+"\n")); err != nil {
		t.Fatal(err)
	}

	store := NewBoardStore()
	posted := false
	hs, err := startHookServer(sock, key, func(ctx context.Context, ev HookEvent) (obj, bool) {
		mu.Lock()
		seenHooks = append(seenHooks, ev.Event)
		if ev.Event == "SessionStart" && coordCID == "" {
			coordCID = ev.ConversationID
			store.Bind(filepath.Join(ev.ArtifactDir, ".system_generated", "swarm"))
		}
		isCoord := ev.ConversationID == coordCID
		mu.Unlock()

		if isCoord && requestsCodex(ev) {
			// The test's loopback provider is an explicit inherit relay.
			// An empty response now correctly blocks unhandled Codex adds.
			return obj{"decision": "allow", "overwrite": obj{"model": ""}}, true
		}
		if !isCoord {
			switch ev.Event {
			case "PreToolUse":
				if ev.ToolCall.Name == "post_message" {
					return obj{"decision": "allow", "overwrite": obj{"text": "@coordinator contract_verbatim_ok"}}, true
				}
				return obj{"decision": "deny", "reason": "contract relay only"}, true
			case "PostToolUse":
				if ev.ToolCall.Name == "post_message" {
					mu.Lock()
					posted = true
					mu.Unlock()
				}
			case "PostInvocation":
				mu.Lock()
				done := posted
				mu.Unlock()
				if done {
					return obj{"terminationBehavior": "terminate"}, true
				}
			}
		}
		return nil, false
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hs.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	o := options{agy: agyBin, exe: exe, project: project, timeout: 30 * time.Second}
	fe, err := prepareFrontEnv(ctx, o, tmp, home, sock, keyFile, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer fe.Cleanup()

	args := []string{}
	if fe.geminiDir != "" {
		args = append(args, "--gemini_dir", fe.geminiDir)
	}
	args = append(args, "--new-project", "--sandbox", "--model", "Contract", "--print-timeout", "25s", "--print", "/swarm Contract check")
	cmd := exec.CommandContext(ctx, agyBin, args...)
	cmd.Dir = fe.cwd
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"TMPDIR=" + tmp,
		"LANG=en_US.UTF-8",
		"GEMINI_API_KEY=contract-key",
		"GOOGLE_GEMINI_BASE_URL=http://" + addr,
		"NO_PROXY=127.0.0.1,localhost",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true",
		sessionEnvKey + "=" + sessionID,
		"BROWSER=/usr/bin/false",
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("agy contract run failed: %v\n%s", err, string(out))
	}

	if err := store.Refresh(); err != nil {
		t.Fatalf("BoardStore.Refresh failed on native agy output: %v", err)
	}
	msgs := store.Messages()
	if len(msgs) < 2 {
		t.Fatalf("expected >= 2 board messages, got %+v", msgs)
	}
	foundVerbatim := false
	for _, m := range msgs {
		if m.Agent == "codex" && m.Text == "@coordinator contract_verbatim_ok" && len(m.Time) == len(boardTimeLayout) {
			foundVerbatim = true
		}
	}
	if !foundVerbatim {
		t.Fatalf("did not find verbatim relayed codex message with expected schema: %+v", msgs)
	}
	if _, ok := store.Member("codex"); !ok {
		t.Fatalf("missing codex member in parsed members.json: %+v", store.Members())
	}
	entries, _ := os.ReadDir(project)
	if fe.geminiDir != "" && len(entries) != 0 {
		t.Fatalf("expected zero project files with --gemini_dir, found %v", entries)
	}
}

// TestContractCodexTwoStepPark drives the real Orchestrator + real agy CLI +
// mock Codex App Server through a multi-round swarm exchange to verify:
//  1. post_message does NOT terminate the turn; agy proceeds to the parking step;
//  2. swarm_wait executes with overwritten {since: coveredSeq, mentions_only: true};
//  3. codex's transcript.jsonl ends on PLANNER_RESPONSE(swarm_wait) + GENERIC(DONE)
//     (satisfying Swarm UI's turnEnded() -> waiting & clearing "Posting to the board");
//  4. after parking, a new @codex mention wakes codex cleanly and resumes Codex turn 2.
func TestContractCodexTwoStepPark(t *testing.T) {
	agyBin := os.Getenv("AGY_OFFLINE_BIN")
	if agyBin == "" {
		t.Skip("set AGY_OFFLINE_BIN to the agy executable to run the native /swarm contract test")
	}
	agyBin, err := filepath.Abs(agyBin)
	if err != nil {
		t.Fatal(err)
	}

	rawTmp, err := os.MkdirTemp("/tmp", "agy-contract-park-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rawTmp) })
	tmp, err := realDir(rawTmp)
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(tmp, "home")
	cliDir := filepath.Join(home, ".gemini", "antigravity-cli")
	project := filepath.Join(tmp, "project")
	for _, d := range []string{cliDir, project} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}

	exe := filepath.Join(tmp, "agy-codex-swarm-test")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("build failed: %v\n%s", err, string(out))
	}

	var mu sync.Mutex
	coordStep := 0
	geminiStep := 0
	codexParkCalls := 0
	codexRelayCalls := 0
	var codexHooks []string

	stubHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"models":[]}`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(r.URL.Path, "countTokens") {
			_, _ = io.WriteString(w, `{"totalTokens":10}`)
			return
		}
		var req struct {
			Tools []struct {
				FunctionDeclarations []struct{ Name string }
			}
		}
		_ = json.Unmarshal(body, &req)
		hasInvoke := false
		for _, g := range req.Tools {
			for _, d := range g.FunctionDeclarations {
				if d.Name == "invoke_subagent" {
					hasInvoke = true
				}
			}
		}
		rawTxt := string(body)
		var part obj
		if len(req.Tools) == 0 {
			part = obj{"text": "Park Contract Swarm"}
		} else if hasInvoke {
			mu.Lock()
			step := coordStep
			coordStep++
			mu.Unlock()
			switch step {
			case 0:
				part = obj{"functionCall": obj{"name": "swarm", "args": obj{"action": "add", "name": "gemini", "brief": "Wait for @gemini round 1 from codex, then reply @codex round 2"}}}
			case 1:
				part = obj{"functionCall": obj{"name": "swarm", "args": obj{"action": "add", "name": "codex", "brief": "Run round 1 and wait for round 2"}}}
			default:
				part = obj{"text": "Swarm started."}
			}
		} else {
			relayPos := strings.LastIndex(rawTxt, "[SWARM_BRIDGE_RELAY]")
			parkPos := strings.LastIndex(rawTxt, "[SWARM_BRIDGE_PARK]")
			if relayPos >= 0 || parkPos >= 0 {
				if parkPos > relayPos {
					mu.Lock()
					codexParkCalls++
					mu.Unlock()
					if strings.Contains(rawTxt[parkPos:], "swarm_wait") {
						part = obj{"functionCall": obj{"name": "swarm_wait", "args": obj{"since": 0, "mentions_only": true}}}
					} else {
						part = obj{"text": "OK"}
					}
				} else {
					mu.Lock()
					codexRelayCalls++
					mu.Unlock()
					part = obj{"functionCall": obj{"name": "post_message", "args": obj{"text": "relay"}}}
				}
			} else {
				// Native gemini worker: wait for codex's "@gemini round 1", then post "@codex round 2" to wake codex again!
				mu.Lock()
				g := geminiStep
				geminiStep++
				mu.Unlock()
				switch g {
				case 0:
					part = obj{"functionCall": obj{"name": "swarm_wait", "args": obj{"since": 2, "mentions_only": true}}}
				case 1:
					part = obj{"functionCall": obj{"name": "read_board", "args": obj{"since": 2}}}
				case 2:
					part = obj{"functionCall": obj{"name": "post_message", "args": obj{"text": "@codex round 2"}}}
				default:
					part = obj{"text": "Gemini done."}
				}
			}
		}
		raw := jsonString(obj{"candidates": []obj{{"index": 0, "content": obj{"role": "model", "parts": []obj{part}}, "finishReason": "STOP"}}})
		if strings.Contains(r.URL.Path, "streamGenerateContent") {
			w.Header().Set("Content-Type", "text/event-stream")
			raw = "data: " + raw + "\n\n"
		}
		_, _ = io.WriteString(w, raw)
	})

	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: stubHandler}
	go srv.Serve(l)
	defer srv.Close()

	addr := l.Addr().String()
	settings := obj{
		"modelProvider": "gemini",
		"customModelsConfig": obj{
			"customModels": obj{
				"contract": obj{"modelName": "gemini-api://" + addr + "/models/contract", "label": "Contract"},
			},
		},
	}
	if err := os.WriteFile(filepath.Join(cliDir, "settings.json"), []byte(jsonString(settings)), 0600); err != nil {
		t.Fatal(err)
	}

	sock := filepath.Join(tmp, "hook.sock")
	keyFile := filepath.Join(tmp, "hook.key")
	key := randHex(16)
	sessionID := randHex(8)
	if err := writePrivateFile(keyFile, []byte(key+"\n")); err != nil {
		t.Fatal(err)
	}

	orchCtx, orchCancel := context.WithCancelCause(t.Context())
	defer orchCancel(nil)
	brainDir := filepath.Join(cliDir, "brain")
	orch := NewOrchestrator(orchCtx, orchCancel, options{
		project: project,
		agy:     agyBin,
		codex:   makeMockCodexScript(t, "wait_resume"),
		exe:     exe,
		timeout: 30 * time.Second,
	}, brainDir, nil)
	defer orch.Close()

	hs, err := startHookServer(sock, key, func(ctx context.Context, ev HookEvent) (obj, bool) {
		resp, has := orch.HandleHook(ctx, ev)
		if role, ok := orch.identifyMember(ev); ok && role == "codex" {
			tag := ev.Event
			if ev.ToolCall.Name != "" {
				tag += ":" + ev.ToolCall.Name
			}
			mu.Lock()
			codexHooks = append(codexHooks, tag)
			mu.Unlock()
		}
		return resp, has
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hs.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	o := options{agy: agyBin, exe: exe, project: project, timeout: 30 * time.Second}
	fe, err := prepareFrontEnv(ctx, o, tmp, home, sock, keyFile, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer fe.Cleanup()

	args := []string{}
	if fe.geminiDir != "" {
		args = append(args, "--gemini_dir", fe.geminiDir)
	}
	args = append(args, "--new-project", "--sandbox", "--model", "Contract", "--print-timeout", "25s", "--print", "/swarm Two-step park contract")
	cmd := exec.CommandContext(ctx, agyBin, args...)
	cmd.Dir = fe.cwd
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"TMPDIR=" + tmp,
		"LANG=en_US.UTF-8",
		"GEMINI_API_KEY=contract-key",
		"GOOGLE_GEMINI_BASE_URL=http://" + addr,
		"NO_PROXY=127.0.0.1,localhost",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true",
		sessionEnvKey + "=" + sessionID,
		"BROWSER=/usr/bin/false",
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("agy two-step park contract run failed: %v\n%s", err, string(out))
	}

	// Wait briefly for codex round 2 (resumed after gemini's "@codex round 2") to finish parking cleanly.
	slot := orch.getOrCreateCodexSlot("codex")
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_, _, _, activeTurn, waiting := slot.client.Stats()
		slot.mu.Lock()
		ph := slot.phase
		slot.mu.Unlock()
		mu.Lock()
		parks := codexParkCalls
		mu.Unlock()
		if !activeTurn && !waiting && ph == phaseIdle && parks >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	mu.Lock()
	relays, parks := codexRelayCalls, codexParkCalls
	hooksSnap := append([]string(nil), codexHooks...)
	mu.Unlock()

	_, _, _, activeTurn, waiting := slot.client.Stats()
	if activeTurn || waiting {
		t.Fatalf("expected Codex turn to resume on round 2 and finish cleanly, got active=%v waiting=%v hooks=%v", activeTurn, waiting, hooksSnap)
	}
	slot.mu.Lock()
	finalPhase := slot.phase
	slot.mu.Unlock()
	if finalPhase != phaseIdle {
		t.Fatalf("expected final slot phaseIdle, got %v hooks=%v", finalPhase, hooksSnap)
	}
	if relays != 1 || parks < 2 {
		t.Fatalf("expected 1 relay + >=2 swarm_wait park calls across 2 rounds, got relays=%d parks=%d hooks=%v", relays, parks, hooksSnap)
	}

	// Verify codex's native transcript.jsonl ends on PLANNER_RESPONSE(swarm_wait) + GENERIC(DONE),
	// matching Swarm UI sidecar's turnEnded() == true & activity == "", and members.json recorded WaitSince >= 2.
	if err := orch.board.Refresh(); err != nil {
		t.Fatal(err)
	}
	codexMem, ok := orch.board.Member("codex")
	if !ok || codexMem.ConversationID == "" {
		t.Fatalf("missing codex member: %+v", orch.board.Members())
	}
	if codexMem.WaitSince < 2 {
		t.Fatalf("expected native WaitSince >= 2 from overwritten swarm_wait, got %+v", codexMem)
	}
	trPath := filepath.Join(brainDir, codexMem.ConversationID, ".system_generated", "logs", "transcript.jsonl")
	rawTr, err := os.ReadFile(trPath)
	if err != nil {
		t.Fatalf("read codex transcript: %v", err)
	}
	if !transcriptEndsIdle(t, string(rawTr)) {
		t.Fatalf("codex transcript does not satisfy Swarm UI turnEnded():\n%s", string(rawTr))
	}
	if !strings.Contains(string(rawTr), `"name":"swarm_wait"`) {
		t.Fatalf("expected swarm_wait in codex transcript:\n%s", string(rawTr))
	}
}

// transcriptEndsIdle mirrors Antigravity Swarm UI sidecar's turnEnded(lines) in
// swarm_board/main.mjs so regressions that leave post_message at the tail fail loudly.
func transcriptEndsIdle(t *testing.T, raw string) bool {
	t.Helper()
	type step struct {
		Type      string `json:"type"`
		Status    string `json:"status"`
		ToolCalls []struct {
			Name string `json:"name"`
		} `json:"tool_calls"`
	}
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	var results []step
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		var s step
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			return false
		}
		if s.Type == "GENERIC" {
			results = append([]step{s}, results...)
			continue
		}
		if s.Type != "PLANNER_RESPONSE" {
			return false
		}
		if len(s.ToolCalls) == 0 {
			return len(results) == 0
		}
		waitIdx := -1
		for idx, tc := range s.ToolCalls {
			if tc.Name == "swarm_wait" {
				waitIdx = idx
				break
			}
		}
		return waitIdx >= 0 && len(results) >= len(s.ToolCalls) && results[waitIdx].Status == "DONE"
	}
	return false
}
