package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
)

func TestSteerStartWindowAndInterruptedWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o, _ := setupOrchestrator(t, options{project: t.TempDir()})
		defer o.Close()
		c := o.getOrCreateCodexSlot("codex").client
		c.started, c.threadID, c.cursor = true, "thread", 1
		seedPost(t, o.board, "gemini", "@codex trigger")
		var startRPC int64
		var starts, steers []string
		c.stdin = testInput(func(b []byte) (int, error) {
			var m obj
			if err := json.Unmarshal(b, &m); err != nil {
				return 0, err
			}
			id, _ := toInt64(m["id"])
			switch m["method"] {
			case "turn/start":
				starts = append(starts, string(b))
				if len(starts) == 1 {
					startRPC = id
					break
				}
				c.deliverRPC(id, obj{"result": obj{"turn": obj{"id": fmt.Sprintf("t%d", len(starts))}}})
			case "turn/steer":
				steers = append(steers, string(b))
				c.deliverRPC(id, obj{"result": obj{"turnId": "t1"}})
			case "turn/interrupt":
				c.deliverRPC(id, obj{"result": obj{}})
				c.handleNotification("turn/completed", obj{"threadId": "thread", "turn": obj{"id": "t1", "status": "interrupted"}})
			}
			return len(b), nil
		})
		pre := func(ctx context.Context) <-chan obj {
			done := make(chan obj, 1)
			go func() {
				r, _ := o.HandleHook(ctx, HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
				done <- r
			}()
			synctest.Wait()
			return done
		}
		stop := func() { o.HandleHook(t.Context(), HookEvent{Event: "Stop", ConversationID: testCodexID}) }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := pre(ctx)
		// Arrive during the RPC. The notification precedes installation of
		// the turn ID; the initial scan must recover #4 but not repeat #2.
		seedPost(t, o.board, "gemini", "gap")
		seedPost(t, o.board, "gemini", "@codex PRIVATE_BODY")
		o.steerActiveCodexWorkers()
		c.deliverRPC(startRPC, obj{"result": obj{"turn": obj{"id": "t1"}}})
		synctest.Wait()
		for range 10 {
			o.steerActiveCodexWorkers()
		}
		synctest.Wait()
		if len(steers) != 1 || !strings.Contains(steers[0], "message #4 from @gemini") ||
			!strings.Contains(steers[0], "read_board(since=1)") || strings.Contains(steers[0], "PRIVATE_BODY") ||
			!strings.Contains(steers[0], `"expectedTurnId":"t1"`) {
			t.Fatalf("unexpected reminders: %v", steers)
		}
		cancel()
		<-first
		stop()
		if c.Cursor() != 1 || o.board.UnreadMention("codex") != 4 {
			t.Fatal("interrupt lost the mention")
		}
		second := pre(t.Context())
		c.steer(t.Context(), "t1", BoardMessage{Seq: 4, Agent: "gemini"})
		if len(starts) != 2 || !strings.Contains(starts[1], "read_board(since=1)") || len(steers) != 1 {
			t.Fatal(starts, steers)
		}
		if _, err := c.execDynamicTool(t.Context(), obj{"threadId": "thread", "turnId": "t2", "tool": "read_board", "arguments": obj{"since": 1}}); err != nil {
			t.Fatal(err)
		}
		finishWaitTurn(c, "t2")
		<-second
		stop()
		if o.board.UnreadMention("codex") != 0 {
			t.Fatal("board read failed")
		}
		// Native model switches and brief-only wakes need no unread mention.
		third := pre(t.Context())
		if len(starts) != 3 {
			t.Fatal("native wake was suppressed")
		}
		finishWaitTurn(c, "t3")
		<-third
	})
}

func TestSteerIsolatedAcrossWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o, dir := setupOrchestrator(t, options{project: t.TempDir()})
		defer o.Close()
		members := o.board.Members()
		members["codex-b"] = MemberSnapshot{ConversationID: "44444444-4444-4444-8444-444444444444", Role: "worker"}
		if err := os.WriteFile(filepath.Join(dir, "members.json"), []byte(jsonString(obj{"members": members})), 0600); err != nil {
			t.Fatal(err)
		}
		if err := o.board.Refresh(); err != nil {
			t.Fatal(err)
		}
		a, b := o.getOrCreateCodexSlot("codex").client, o.getOrCreateCodexSlot("codex-b").client
		release := make(chan struct{})
		var recipients []string
		for _, c := range []*codexClient{a, b} {
			c.started, c.threadID = true, "thread"
			c.stdin = testInput(func(buf []byte) (int, error) {
				var m obj
				if err := json.Unmarshal(buf, &m); err != nil {
					return 0, err
				}
				id, _ := toInt64(m["id"])
				if m["method"] == "turn/start" {
					c.deliverRPC(id, obj{"result": obj{"turn": obj{"id": "t1"}}})
				} else {
					recipients = append(recipients, c.name)
					if c == a {
						<-release
					}
					c.deliverRPC(id, obj{"result": obj{"turnId": "t1"}})
				}
				return len(buf), nil
			})
			go c.RunTurn(t.Context())
		}
		synctest.Wait()
		post := func(name string) {
			seedPost(t, o.board, "gemini", "@"+name+" urgent")
			ev := HookEvent{Event: "PostToolUse", ConversationID: testGemID}
			ev.ToolCall.Name = "post_message"
			o.HandleHook(t.Context(), ev)
			synctest.Wait()
		}
		post("codex")
		post("codex-b")
		if strings.Join(recipients, ",") != "codex,codex-b" {
			t.Error("worker B blocked behind A", recipients)
		}
		close(release)
		synctest.Wait()
		finishWaitTurn(a, "t1")
		finishWaitTurn(b, "t1")
		synctest.Wait()
		if strings.Join(recipients, ",") != "codex,codex-b" {
			t.Fatal(recipients)
		}
	})
}
