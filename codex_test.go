package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestModelLookupCancellationWithInheritedPipes(t *testing.T) {
	// The launcher dies on cancellation. Its child inherits stdout and
	// waits for stdin to close, so killing only the launcher is insufficient.
	bin := filepath.Join(t.TempDir(), "codex")
	const script = `#!/bin/sh
read -r request || exit 1
exec 3<&0
cat <&3 &
echo ready > "$0.ready"
wait
`
	if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := QueryCodexModels(ctx, bin)
		done <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(bin + ".ready"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("launcher did not start")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected lookup error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("model lookup stuck waiting for inherited stdout")
	}
}

// Unit tests without a subprocess consume the tool result directly.
func (c *codexClient) execDynamicTool(ctx context.Context, p obj) (obj, error) {
	req := newToolRequest(ctx, p)
	defer req.cancel()
	result, err := c.prepareTool(req)
	if err == nil && p["tool"] == "read_board" {
		for _, msg := range result["messages"].([]BoardMessage) {
			c.MarkRead(msg.Seq)
		}
		c.syncRoster(c.ModelLabel())
	}
	return result, err
}

// TestHelperCodexAppServer acts as a fake `codex app-server --stdio` subprocess
// when invoked with GO_TEST_CODEX_HELPER=1.
func TestHelperCodexAppServer(t *testing.T) {
	mode := os.Getenv("GO_TEST_CODEX_HELPER")
	if mode == "" {
		return
	}
	enc := json.NewEncoder(os.Stdout)
	send := func(m obj) { _ = enc.Encode(m) }
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64<<10), 4<<20)

	var threadID = "thr_test_1"
	var turnCount int
	var activeTurn string
	var sawSteer bool
	confirm := func(call, tool string) {
		send(obj{"method": "item/completed", "params": obj{"threadId": threadID, "turnId": activeTurn, "item": obj{
			"type": "dynamicToolCall", "tool": tool, "id": call, "status": "completed", "success": true,
		}}})
	}

	for sc.Scan() {
		var m obj
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		method, _ := m["method"].(string)
		id := m["id"]

		switch method {
		case "initialize":
			send(obj{"id": id, "result": obj{"userAgent": "mock-codex"}})
		case "initialized":
		case "thread/start":
			send(obj{"id": id, "result": obj{"thread": obj{"id": threadID}, "model": "gpt-default-from-config"}})
		case "thread/name/set":
			send(obj{"id": id, "result": obj{}})
		case "turn/interrupt":
			send(obj{"id": id, "result": obj{}})
			if activeTurn != "" {
				send(obj{"method": "turn/completed", "params": obj{
					"threadId": threadID, "turn": obj{"id": activeTurn, "status": "interrupted"},
				}})
			}
		case "turn/steer":
			sawSteer = true
			send(obj{"id": id, "result": obj{"turnId": activeTurn}})
			// After steer arrives in steer mode, post acknowledgment and finish turn.
			if mode == "steer" {
				send(obj{"id": "tc_steer", "method": "item/tool/call", "params": obj{
					"threadId": threadID, "turnId": activeTurn, "callId": "c_steer",
					"tool": "post_message", "arguments": obj{"text": "@gemini received steer!"},
				}})
			}
		case "turn/start":
			if mode == "record_start" || mode == "hold_start" {
				if err := os.WriteFile("turn-started", []byte("started"), 0600); err != nil {
					os.Exit(1)
				}
				if mode == "hold_start" {
					continue
				}
			}
			turnCount++
			activeTurn = fmt.Sprintf("turn_%d", turnCount)
			send(obj{"id": id, "result": obj{"turn": obj{"id": activeTurn}}})

			switch mode {
			case "oversize":
				// More than one scanner buffer without a newline. The parent
				// must stop the writer even though it cannot read this line.
				block := strings.Repeat("x", 1<<20)
				for range 34 {
					if _, err := os.Stdout.WriteString(block); err != nil {
						os.Exit(0)
					}
				}
			case "stall_stdin":
				send(obj{"id": "blocked", "method": "item/tool/call", "params": obj{
					"threadId": threadID, "turnId": activeTurn,
					"tool": "read_board", "arguments": obj{"since": 0},
				}})
				time.Sleep(12 * time.Second)
				os.Exit(1)
			case "wait_finish":
				// One complete turn per wake on the same thread.
				if turnCount > 1 {
					send(obj{"id": "tc_4", "method": "item/tool/call", "params": obj{
						"threadId": threadID, "turnId": activeTurn, "callId": "c4", "tool": "read_board", "arguments": obj{"since": 1},
					}})
					continue
				}
				send(obj{"id": "tc_1", "method": "item/tool/call", "params": obj{
					"threadId": threadID, "turnId": activeTurn, "callId": "c1",
					"tool": "read_board", "arguments": obj{"since": 0},
				}})
			case "tokens":
				// Ignore foreign thread, stay below limit, then exceed limit.
				send(obj{"method": "thread/tokenUsage/updated", "params": obj{
					"threadId": "foreign", "tokenUsage": obj{"total": obj{"totalTokens": 999}},
				}})
				send(obj{"method": "thread/tokenUsage/updated", "params": obj{
					"threadId": threadID, "tokenUsage": obj{"total": obj{"totalTokens": 50}},
				}})
				send(obj{"method": "thread/tokenUsage/updated", "params": obj{
					"threadId": threadID, "tokenUsage": obj{"total": obj{"totalTokens": 120}},
				}})
			case "steer":
				// Stay mid-turn waiting for turn/steer!
				send(obj{"id": "tc_s0", "method": "item/tool/call", "params": obj{
					"threadId": threadID, "turnId": activeTurn, "callId": "cs0",
					"tool": "read_board", "arguments": obj{"since": 0},
				}})
			case "crash":
				fmt.Fprintln(os.Stderr, "simulated auth failure: token expired")
				os.Exit(2)
			}
		default:
			// Handle responses to our server-initiated item/tool/call requests!
			if method == "" && id != nil {
				switch id {
				case "tc_s0":
					confirm("cs0", "read_board")
				case "tc_1":
					confirm("c1", "read_board")
					send(obj{"id": "tc_2", "method": "item/tool/call", "params": obj{
						"threadId": threadID, "turnId": activeTurn, "callId": "c2",
						"tool": "post_message", "arguments": obj{"text": "@gemini round 1"},
					}})
				case "tc_2":
					confirm("c2", "post_message")
					send(obj{"id": "tc_3", "method": "item/tool/call", "params": obj{
						"threadId": threadID, "turnId": activeTurn, "callId": "c3",
						"tool": "swarm_wait", "arguments": obj{"since": 2, "mentions_only": true},
					}})
				case "tc_3":
					if !strings.Contains(jsonString(m["result"]), "finish_turn") {
						os.Exit(2)
					}
					fallthrough
				case "tc_4":
					if id == "tc_4" {
						confirm("c4", "read_board")
					}
					send(obj{"method": "turn/completed", "params": obj{
						"threadId": threadID, "turn": obj{"id": activeTurn, "status": "completed"},
					}})
				case "tc_steer":
					if sawSteer {
						confirm("c_steer", "post_message")
						send(obj{"method": "turn/completed", "params": obj{
							"threadId": threadID, "turn": obj{"id": activeTurn, "status": "completed"},
						}})
					}
				}
			}
		}
	}
	os.Exit(0)
}

func makeMockCodexScript(t *testing.T, mode string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(t.TempDir(), "mock-codex.sh")
	body := fmt.Sprintf("#!/bin/sh\nGO_TEST_CODEX_HELPER=%s exec %s -test.run=^TestHelperCodexAppServer$\n", mode, shellQuote(exe))
	if err := os.WriteFile(script, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	return script
}

func setupTestBoard(t *testing.T) *BoardStore {
	t.Helper()
	dir := t.TempDir()
	store := NewBoardStore()
	store.Bind(dir)
	m := obj{"title": "test", "members": obj{
		"codex": obj{"conversation_id": "22222222-2222-4222-8222-222222222222", "role": "worker", "phase": "RUNNING", "last_read_seq": 0},
	}}
	if err := os.WriteFile(filepath.Join(dir, "members.json"), []byte(jsonString(m)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "board.jsonl"), []byte(`{"seq":1,"agent":"coordinator","text":"@codex task","time":"2026-12-22 09:00:00","kind":"brief"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_ = store.Refresh()
	return store
}

func TestCodexClientWaitAndNewTurn(t *testing.T) {
	store := setupTestBoard(t)
	opts := options{
		codex:      makeMockCodexScript(t, "wait_finish"),
		project:    t.TempDir(),
		codexModel: "gpt-5.4",
		sandbox:    "read-only",
		maxTurns:   2,
		maxTools:   20,
	}
	c := newCodexClient(t.Context(), "codex", modelSpec{}, opts, store, nil, nil)
	defer c.Stop("test done")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	posts, missing, _, notice := c.RunTurn(ctx)
	if notice != "" || missing != 0 || len(posts) != 1 || posts[0] != "@gemini round 1" || c.Cursor() != 1 {
		t.Fatalf("unexpected turn 1: posts=%v missing=%d notice=%q", posts, missing, notice)
	}
	if turns, _, _, active := c.Stats(); turns != 1 || active {
		t.Fatal("swarm_wait left a live turn")
	}
	seedPost(t, store, "gemini", "@codex round 2")
	posts, missing, _, notice = c.RunTurn(ctx)
	if notice != "" || missing != 0 || len(posts) != 0 || c.Cursor() != 2 {
		t.Fatal(posts, missing, notice, c.Cursor())
	}
	if turns, _, _, active := c.Stats(); turns != 2 || active {
		t.Fatal("expected completed second turn")
	}

}

func TestCodexClientMidTurnSteer(t *testing.T) {
	store := setupTestBoard(t)
	opts := options{
		codex:      makeMockCodexScript(t, "steer"),
		project:    t.TempDir(),
		codexModel: "gpt-5.4",
		sandbox:    "read-only",
		maxTurns:   2,
		maxTools:   20,
	}
	c := newCodexClient(t.Context(), "codex", modelSpec{}, opts, store, nil, nil)
	defer c.Stop("test done")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan []string, 1)
	go func() {
		outbox, _, _, _ := c.RunTurn(ctx)
		done <- outbox
	}()

	// Wait until turn is active, then steer mid-turn!
	for c.Cursor() != 1 {
		if ctx.Err() != nil {
			t.Fatal("no initial read")
		}
		time.Sleep(10 * time.Millisecond)
	}
	seedPost(t, store, "gemini", "@codex urgent update")
	c.notifySteer()
	outbox := <-done
	if len(outbox) != 1 || outbox[0] != "@gemini received steer!" {
		t.Fatalf("unexpected steered outbox: %v", outbox)
	}
	if c.Cursor() != 1 || store.UnreadMention("codex") != 2 {
		t.Fatal("steer acknowledged an unread mention")
	}

}

func TestCodexClientTokenBudgetAndStderrCapture(t *testing.T) {
	store := setupTestBoard(t)
	opts := options{
		codex:          makeMockCodexScript(t, "tokens"),
		project:        t.TempDir(),
		codexModel:     "gpt-5.4",
		sandbox:        "read-only",
		maxTurns:       2,
		maxTools:       20,
		maxCodexTokens: 100,
	}
	c := newCodexClient(t.Context(), "codex", modelSpec{}, opts, store, nil, nil)
	defer c.Stop("test done")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, _, notice := c.RunTurn(ctx)
	if !strings.Contains(notice, "token limit") {
		t.Fatalf("expected token limit stop notice, got %q", notice)
	}
	if stopped, _ := c.IsStopped(); !stopped {
		t.Fatal("codex worker should be stopped after token budget exceeded")
	}

	// Verify stderr diagnostic capture on crash.
	optsCrash := opts
	optsCrash.codex = makeMockCodexScript(t, "crash")
	optsCrash.maxCodexTokens = 0
	c2 := newCodexClient(t.Context(), "codex", modelSpec{}, optsCrash, store, nil, nil)
	defer c2.Stop("test done")
	_, _, _, notice2 := c2.RunTurn(ctx)
	if !strings.Contains(c2.stderr.String(), "simulated auth failure: token expired") || notice2 == "" || strings.Contains(notice2, "token expired") {
		t.Fatalf("stderr must be captured locally only, got %q", notice2)
	}
}

func TestParseModelSpecAndResolvedDefault(t *testing.T) {
	for _, tc := range []struct {
		raw, model, effort string
	}{
		{"", "", ""},
		{"gpt-6.3-astra", "gpt-6.3-astra", ""},
		{"gpt-6.3-astra:high", "gpt-6.3-astra", "high"},
		{"gpt-6.3-astra (xhigh)", "gpt-6.3-astra", "xhigh"},
		{"codex:gpt-6.2-sol:low", "gpt-6.2-sol", "low"},
		{"gpt-6.2-sol medium", "gpt-6.2-sol", "medium"},
	} {
		got := parseModelSpec(tc.raw)
		if got.model != tc.model || got.effort != tc.effort {
			t.Errorf("parseModelSpec(%q) = %+v, want {%q %q}", tc.raw, got, tc.model, tc.effort)
		}
	}

	// Verify resolvedModel from thread/start is displayed when model was omitted.
	store := setupTestBoard(t)
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{
		codex:   makeMockCodexScript(t, "wait_finish"),
		project: t.TempDir(),
	}, store, nil, nil)
	defer c.Stop("done")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, _, _ = c.RunTurn(ctx)
	if got := c.ModelLabel(); got != "gpt-default-from-config" {
		t.Fatalf("expected resolved default model label, got %q", got)
	}
	// No turn is parked inside Codex.
	c.SetModel(parseModelSpec("gpt-6.3-astra:high"))
	if got := c.ModelLabel(); got != "gpt-6.3-astra (high)" {
		t.Fatalf("expected switched model label, got %q", got)
	}
}
