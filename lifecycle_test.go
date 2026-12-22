package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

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
					c.signalPause(turnPause{turnID: "t1", kind: pauseStopped})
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
		go func() { defer close(finished); c.RunOrResumeTurn(ctx) }()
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
		go c.RunOrResumeTurn(t.Context())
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
	go func() { defer close(runDone); c.RunOrResumeTurn(t.Context()) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, calls, _, _, _ := c.Stats()
		if calls > 0 {
			if !c.writeMu.TryLock() {
				break
			}
			c.writeMu.Unlock()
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
