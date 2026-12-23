package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Unit tests without a subprocess consume the tool result directly.
func (c *codexClient) execDynamicTool(ctx context.Context, p obj) (obj, error) {
	var result obj
	err := ctx.Err()
	req := newToolRequest(ctx, p)
	defer req.cancel()
	c.dispatchTool(req, func(v obj, e error) error {
		result, err = v, e
		return nil
	})
	if result == nil && err == nil {
		err = ctx.Err()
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
			case "stall_stdin":
				send(obj{"id": "blocked", "method": "item/tool/call", "params": obj{
					"threadId": threadID, "turnId": activeTurn,
					"tool": "read_board", "arguments": obj{"since": 0},
				}})
				time.Sleep(12 * time.Second)
				os.Exit(1)
			case "wait_resume":
				// Call read_board -> post_message -> swarm_wait -> read_board -> complete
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
				case "tc_1":
					send(obj{"id": "tc_2", "method": "item/tool/call", "params": obj{
						"threadId": threadID, "turnId": activeTurn, "callId": "c2",
						"tool": "post_message", "arguments": obj{"text": "@gemini round 1"},
					}})
				case "tc_2":
					send(obj{"id": "tc_3", "method": "item/tool/call", "params": obj{
						"threadId": threadID, "turnId": activeTurn, "callId": "c3",
						"tool": "swarm_wait", "arguments": obj{"since": 2, "mentions_only": true},
					}})
				case "tc_3":
					// Resumed from swarm_wait! Read board and complete turn.
					send(obj{"id": "tc_4", "method": "item/tool/call", "params": obj{
						"threadId": threadID, "turnId": activeTurn, "callId": "c4",
						"tool": "read_board", "arguments": obj{"since": 2},
					}})
				case "tc_4":
					send(obj{"method": "turn/completed", "params": obj{
						"threadId": threadID, "turn": obj{"id": activeTurn, "status": "completed"},
					}})
				case "tc_steer":
					if sawSteer {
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

func TestCodexClientWaitAndResume(t *testing.T) {
	store := setupTestBoard(t)
	opts := options{
		codex:      makeMockCodexScript(t, "wait_resume"),
		project:    t.TempDir(),
		codexModel: "gpt-5.4",
		sandbox:    "read-only",
		maxTurns:   2,
		maxTools:   20,
	}
	c := newCodexClient(t.Context(), "codex", modelSpec{}, opts, store, nil, nil)
	defer c.Stop("test done")

	// First call runs until Codex calls swarm_wait and returns the queued post!
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	outbox, covered, _, notice := c.RunOrResumeTurn(ctx)
	if notice != "" || len(outbox) != 1 || outbox[0] != "@gemini round 1" || covered < 1 {
		t.Fatalf("unexpected pause 1: outbox=%v covered=%d notice=%q", outbox, covered, notice)
	}
	turns, _, _, activeTurn, waiting := c.Stats()
	if turns != 1 || !activeTurn || !waiting {
		t.Fatalf("expected active turn paused in swarm_wait: turns=%d active=%v waiting=%v", turns, activeTurn, waiting)
	}

	// Simulate Gemini replying on board.
	seedPost(t, store, "gemini", "@codex round 2")

	// Second call resumes the SAME paused swarm_wait inside Turn 1 (still turns == 1)!
	outbox2, _, _, notice2 := c.RunOrResumeTurn(ctx)
	if notice2 != "" || len(outbox2) != 0 {
		t.Fatalf("unexpected resume result: outbox=%v notice=%q", outbox2, notice2)
	}
	turns, _, _, activeTurn, waiting = c.Stats()
	if turns != 1 || activeTurn || waiting {
		t.Fatalf("expected Turn 1 completed cleanly: turns=%d active=%v waiting=%v", turns, activeTurn, waiting)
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
		outbox, _, _, _ := c.RunOrResumeTurn(ctx)
		done <- outbox
	}()

	// Wait until turn is active, then steer mid-turn!
	deadline := time.Now().Add(3 * time.Second)
	steered := false
	for time.Now().Before(deadline) {
		if c.Steer(2, "gemini", "@codex urgent update") {
			steered = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !steered {
		t.Fatal("failed to steer active Codex turn")
	}
	outbox := <-done
	if len(outbox) != 1 || outbox[0] != "@gemini received steer!" {
		t.Fatalf("unexpected steered outbox: %v", outbox)
	}
	if !c.ConsumeSteeredWake(2) || c.ConsumeSteeredWake(2) {
		t.Fatal("steered wake deduplication did not fire exactly once")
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
	_, _, _, notice := c.RunOrResumeTurn(ctx)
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
	_, _, _, notice2 := c2.RunOrResumeTurn(ctx)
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
		codex:   makeMockCodexScript(t, "wait_resume"),
		project: t.TempDir(),
	}, store, nil, nil)
	defer c.Stop("done")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, _, _ = c.RunOrResumeTurn(ctx)
	if got := c.ModelLabel(); got != "gpt-default-from-config" {
		t.Fatalf("expected resolved default model label, got %q", got)
	}
	// An outstanding wait still belongs to the old turn until interrupted.
	c.SetModel(parseModelSpec("gpt-6.3-astra:high"))
	if got := c.ModelLabel(); got != "[pending] gpt-6.3-astra (high)" {
		t.Fatalf("expected switched model label, got %q", got)
	}
}
