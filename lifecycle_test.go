package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestShutdownReleasesQueuedWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, setupTestBoard(t), nil, nil)
		defer c.Stop("cleanup")
		c.threadID, c.turnID = "thread", "t1"
		var frames []string
		c.stdin = testInput(func(data []byte) (int, error) {
			var msg obj
			if err := json.Unmarshal(data, &msg); err != nil {
				return 0, err
			}
			frames = append(frames, msg["method"].(string))
			return len(data), nil
		})
		if err := c.acquireWriter(t.Context()); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- c.sendContext(t.Context(), obj{"method": "turn/start"}) }()
		synctest.Wait()
		// No process owns this reader. EOF must close done exactly once
		// and release the caller even while the writer is still busy.
		c.readLoop(io.NopCloser(strings.NewReader("")))
		synctest.Wait()
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("queued request sent after shutdown")
			}
		default:
			t.Fatal("queued request still blocked")
		}
		c.releaseWriter()
		c.closeInput()
		if len(frames) != 1 || frames[0] != "turn/interrupt" || c.stdin != nil {
			t.Fatal("lost shutdown interrupt or failed to close stdin", frames)
		}
	})
}

func TestTurnEndPreservesInProgressFrames(t *testing.T) {
	for _, kind := range []string{"turn/steer", "swarm_wait", "tool-error"} {
		t.Run(kind, func(t *testing.T) {
			board := setupTestBoard(t)
			c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, board, nil, nil)
			defer c.Stop("cleanup")
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			defer w.Close()
			c.started, c.threadID, c.stdin = true, "thread", w
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			if err := r.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReader(r)
			readFrame := func() obj {
				t.Helper()
				data, err := reader.ReadBytes('\n')
				if err != nil {
					t.Fatalf("incomplete frame (%d bytes): %v", len(data), err)
				}
				var msg obj
				if err := json.Unmarshal(data, &msg); err != nil {
					t.Fatal(err)
				}
				return msg
			}
			started := make(chan struct{}, 1)
			c.onNote = func(event string, _ ...any) {
				if event == "codex_turn_start" {
					started <- struct{}{}
				}
			}
			done := make(chan string, 1)
			start := func(turn string) {
				t.Helper()
				go func() {
					_, _, _, notice := c.RunTurn(ctx)
					done <- notice
				}()
				m := readFrame()
				id, ok := toInt64(m["id"])
				if !ok || m["method"] != "turn/start" {
					t.Fatal("expected turn/start")
				}
				c.deliverRPC(id, obj{"result": obj{"turn": obj{"id": turn}}})
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			finish := func(turn string) {
				t.Helper()
				finishWaitTurn(c, turn)
				select {
				case notice := <-done:
					if notice != "" {
						t.Fatal(notice)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			// Enlarge only the ID so each real frame exceeds pipe capacity.
			// Peek proves Encode started before turn/completed cancels the sender.
			largeID := strings.Repeat("a", 1<<20)
			start(largeID)
			if kind == "turn/steer" {
				seedPost(t, board, "gemini", "@codex urgent")
				c.notifySteer()
			} else {
				c.spawnToolCall(largeID, obj{"threadId": "thread", "turnId": largeID, "callId": "tool", "tool": kind, "arguments": obj{"since": 0}})
			}
			if _, err := reader.Peek(1); err != nil {
				t.Fatal(err)
			}
			finish(largeID)
			frame := readFrame()
			if kind == "turn/steer" {
				if frame["method"] != kind || frame["params"].(obj)["expectedTurnId"] != largeID {
					t.Fatal("lost steer target")
				}
			} else if frame["id"] != largeID || frame["result"].(obj)["success"] != (kind == "swarm_wait") {
				t.Fatal("wrong tool response")
			}
			start("next")
			finish("next")
			if stopped, reason := c.IsStopped(); stopped {
				t.Fatal("worker stopped", reason)
			}
		})
	}
}

func TestOversizedNotificationStopsWorker(t *testing.T) {
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{
		project: t.TempDir(), codex: makeMockCodexScript(t, "oversize"),
	}, setupTestBoard(t), nil, nil)
	defer c.Stop("cleanup")
	done := make(chan string, 1)
	go func() {
		_, _, _, notice := c.RunTurn(t.Context())
		done <- notice
	}()
	select {
	case notice := <-done:
		if notice == "" || !strings.Contains(c.stopReason, "stdout") {
			t.Fatalf("missing scanner failure: %q %q", notice, c.stopReason)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("reader waited for a child blocked on stdout")
	}
	select {
	case <-c.done:
	default:
		t.Fatal("child not reaped")
	}
}

func TestRPCWriteCancellation(t *testing.T) {
	for _, mode := range []string{"queued", "writing"} {
		t.Run(mode, func(t *testing.T) {
			c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, setupTestBoard(t), nil, nil)
			defer c.Stop("cleanup")
			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			defer writer.Close()
			c.stdin = writer
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			if mode == "queued" {
				if err := c.acquireWriter(t.Context()); err != nil {
					t.Fatal(err)
				}
				defer c.releaseWriter()
			}
			go func() {
				_, err := c.rpc(ctx, "turn/start", obj{"input": strings.Repeat("a", 1<<20)})
				done <- err
			}()
			if mode == "writing" {
				// A byte proves that the writer is inside the frame.
				_ = reader.SetReadDeadline(time.Now().Add(3 * time.Second))
				if _, err := reader.Read(make([]byte, 1)); err != nil {
					t.Fatal(err)
				}
			} else {
				deadline := time.Now().Add(3 * time.Second)
				for {
					c.rpcMu.Lock()
					pending := len(c.pendingRPC)
					c.rpcMu.Unlock()
					if pending == 1 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("RPC not queued")
					}
					time.Sleep(time.Millisecond)
				}
			}
			cancel()
			select {
			case err := <-done:
				if err == nil || len(c.pendingRPC) != 0 {
					t.Fatalf("RPC still pending or succeeded: %v", err)
				}
				if mode == "queued" && (!errors.Is(err, context.Canceled) || c.stdin == nil) {
					t.Fatalf("cancelled before writing: %v", err)
				}
				if mode == "writing" && c.stdin != nil {
					t.Fatal("partial frame left stream reusable")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("cancel did not interrupt writer")
			}
		})
	}
}

func TestCancelledTurnWaitsForItsCompletion(t *testing.T) {
	board := setupTestBoard(t)
	synctest.Test(t, func(t *testing.T) {
		c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, board, nil, nil)
		defer c.Stop("done")
		c.started, c.threadID = true, "thread"
		starts := 0
		interrupted := false
		complete := func(id, status string) {
			c.handleNotification("turn/completed", obj{"threadId": "thread", "turn": obj{"id": id, "status": status}})
		}
		c.stdin = testInput(func(b []byte) (int, error) {
			var msg obj
			if err := json.Unmarshal(b, &msg); err != nil {
				return 0, err
			}
			id, _ := toInt64(msg["id"])
			switch msg["method"] {
			case "turn/start":
				starts++
				if starts == 2 {
					// A duplicate completion and a delayed pause from the previous
					// turn arrive while turn/start is still in flight.
					complete("t1", "interrupted")
					c.notifyChange()
				}
				c.deliverRPC(id, obj{"result": obj{"turn": obj{"id": fmt.Sprintf("t%d", starts)}}})
			case "turn/interrupt":
				interrupted = true
				c.deliverRPC(id, obj{"result": obj{}})
			}
			return len(b), nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		finished := make(chan struct{})
		go func() { defer close(finished); c.RunTurn(ctx) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("released turn before the interrupt was confirmed")
		default:
		}
		if starts != 1 || !interrupted {
			t.Fatalf("reused worker before interrupt completed: starts=%d interrupt=%v", starts, interrupted)
		}
		complete("t1", "interrupted")
		<-finished
		go c.RunTurn(t.Context())
		synctest.Wait()
		if stopped, reason := c.IsStopped(); starts != 2 || stopped || c.turnID != "t2" {
			t.Fatalf("stale completion ended next turn: starts=%d turn=%s stopped=%v %s", starts, c.turnID, stopped, reason)
		}
		complete("t2", "completed")
		synctest.Wait()
	})
}

func TestStopWhileToolReplyBlocks(t *testing.T) {
	board := setupTestBoard(t)
	seedPost(t, board, "gemini", strings.Repeat("A", 2<<20))
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{
		project: t.TempDir(), codex: makeMockCodexScript(t, "stall_stdin"),
	}, board, nil, nil)
	defer c.Stop("done")
	runDone := make(chan struct{})
	go func() { defer close(runDone); c.RunTurn(t.Context()) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, calls, _, _ := c.Stats()
		if calls > 0 && len(c.writer) != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("tool reply never reached stdin")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); c.Stop("removed by swarm kill") }()
	select {
	case <-stopped:
	case <-time.After(6 * time.Second):
		t.Fatal("blocked stdin prevented process shutdown")
	}
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("turn did not exit with the worker")
	}
	if c.Cursor() != 0 {
		t.Fatalf("incomplete write advanced cursor to %d", c.Cursor())
	}
	select {
	case <-c.done:
	default:
		t.Fatal("worker was not reaped")
	}
}
