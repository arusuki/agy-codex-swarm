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
