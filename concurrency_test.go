package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
)

// The same startup window can contain early calls, receipts, a delayed
// completion for an older turn, and the current turn's completion.
func TestTurnStartReceiptOwnership(t *testing.T) {
	for _, mode := range []string{"cancel", "rpc-error", "missing-id", "early-end"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o, _ := setupOrchestrator(t, options{})
				defer o.Close()
				slot := o.getOrCreateCodexSlot("codex")
				c := slot.client
				c.started, c.threadID, c.lastCompleted = true, "thread", "previous"
				var start int64
				c.stdin = testInput(func(b []byte) (int, error) {
					var m obj
					if err := json.Unmarshal(b, &m); err != nil {
						return 0, err
					}
					if m["method"] == "turn/start" {
						start, _ = toInt64(m["id"])
					}
					return len(b), nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan obj, 1)
				go func() {
					r, _ := o.HandleHook(ctx, HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
					done <- r
				}()
				synctest.Wait()
				if start == 0 {
					t.Fatal("no start RPC")
				}
				for i := 1; i <= 3; i++ {
					spawnPost(c, i)
				}
				c.spawnToolCall("read", obj{"threadId": "thread", "turnId": "t1", "callId": "r", "tool": "read_board", "arguments": obj{"since": 0}})
				synctest.Wait()
				toolReceipt(c, "t1", "p3", "post_message", true)
				toolReceipt(c, "t1", "p1", "post_message", true)
				toolReceipt(c, "t1", "r", "read_board", true)
				if c.Cursor() != 0 {
					t.Fatal("committed a page before identifying its turn")
				}
				switch mode {
				case "cancel":
					cancel()
				case "rpc-error":
					c.deliverRPC(start, obj{"error": obj{"message": "error"}})
				case "missing-id":
					c.deliverRPC(start, obj{"result": obj{}})
				case "early-end":
					toolReceipt(c, "t1", "p2", "post_message", false)
					c.handleNotification("turn/completed", obj{"threadId": "thread", "turn": obj{"id": "older", "status": "failed"}})
					finishWaitTurn(c, "t1")
					c.deliverRPC(start, obj{"result": obj{"turn": obj{"id": "t1"}}})
				}
				synctest.Wait()
				select {
				case r := <-done:
					if (r == nil) != (mode == "cancel") {
						t.Fatalf("unexpected hook result %v", r)
					}
				default:
					c.Stop("test cleanup")
					t.Fatal("turn blocked after start")
				}
				if len(slot.outbox) < 2 || !slices.Equal(slot.outbox[:2], []string{"post 1", "post 3"}) || c.startingTurn || len(c.posts)+len(c.reads) != 0 {
					t.Fatal("lost or unsettled early receipts", slot.outbox)
				}
				if mode == "early-end" {
					if c.halt != nil || c.lastCompleted != "t1" || c.Cursor() != 1 || len(slot.outbox) != 2 {
						t.Fatal("wrong completion", c.halt, c.lastCompleted, slot.outbox)
					}
				} else if !c.stopped || c.Cursor() != 0 || (mode == "cancel" && (!slot.undelivered || len(slot.outbox) != 2)) {
					t.Fatal("untracked turn or missing backlog", slot.outbox)
				}
			})
		})
	}
}

func TestWorkingIgnoresPostInvocationButAcceptsStop(t *testing.T) {
	o, _ := setupOrchestrator(t, options{maxFront: 1})
	defer o.Close()
	slot := o.getOrCreateCodexSlot("codex")
	slot.phase, slot.workGen = phaseWorking, 4
	ev := HookEvent{Event: "PostInvocation", ConversationID: testCodexID, InvocationNum: 0}
	if r, has := o.HandleHook(t.Context(), ev); has || r != nil || slot.phase != phaseWorking || slot.workGen != 4 || o.frontCalls != 0 || o.ctx.Err() != nil {
		t.Fatal("late completion consumed a turn or disturbed work", r, slot.phase, slot.workGen)
	}
	ev.Event = "Stop"
	o.HandleHook(t.Context(), ev)
	if slot.phase != phaseIdle || slot.workGen != 5 {
		t.Fatal("Stop did not immediately cancel work")
	}
}

func TestRelayRetryChecksOriginalBoundary(t *testing.T) {
	for _, end := range []string{"Stop", "PostInvocation", "tool-error"} {
		t.Run(end, func(t *testing.T) {
			o, _ := setupOrchestrator(t, options{})
			defer o.Close()
			s := o.getOrCreateCodexSlot("codex")
			const body = "@gemini result"
			seedPost(t, o.board, "codex", body) // earlier identical post is unrelated
			s.phase, s.outbox = phaseRelaying, []string{body, body}
			hook := func(event, id, problem string) obj {
				ev := HookEvent{Event: event, ConversationID: testCodexID, Error: problem}
				ev.ToolCall.ID, ev.ToolCall.Name = id, "post_message"
				r, _ := o.HandleHook(t.Context(), ev)
				return r
			}
			if hook("PreToolUse", "a", "")["decision"] != "allow" {
				t.Fatal("initial post denied")
			}
			if end == "tool-error" {
				hook("PostToolUse", "a", "unknown result")
				hook("PostInvocation", "", "")
			} else {
				hook(end, "", "")
			}
			hook("PreInvocation", "", "")
			// The commit can arrive even after the retry prompt was built.
			seedPost(t, o.board, "codex", body)
			hook("PostToolUse", "a", "")
			if hook("PreToolUse", "b", "")["decision"] != "allow" || len(s.outbox) != 1 || s.postAfter != 3 {
				t.Fatal("did not advance exactly one post", s.outbox, s.postAfter)
			}
			hook("Stop", "", "")
			hook("PreInvocation", "", "")
			if hook("PreToolUse", "c", "")["decision"] != "allow" || len(s.outbox) != 1 {
				t.Fatal("reused previous commit")
			}
			hook("Stop", "", "")
			seedPost(t, o.board, "codex", body)
			hook("PreInvocation", "", "")
			if hook("PreToolUse", "d", "")["decision"] == "allow" || len(s.outbox) != 0 || s.phase != phaseParking {
				t.Fatal("duplicate final post allowed", s.outbox, s.phase)
			}
		})
	}
}

func TestConcurrentModelDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o, _ := setupOrchestrator(t, options{})
		defer o.Close()
		release := make(chan struct{})
		calls := 0
		o.lookupModelsFn = func(ctx context.Context, _ string) ([]CodexModelInfo, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("try again")
			}
			<-release
			return []CodexModelInfo{{ID: "model"}}, ctx.Err()
		}
		if len(o.getCodexModels(t.Context())) != 0 {
			t.Fatal("unexpected result")
		}
		ev := HookEvent{ConversationID: testCoordID, Event: "PostToolUse"}
		ev.ToolCall.Name, ev.ToolCall.Args = "swarm", obj{"action": "models"}
		o.HandleHook(t.Context(), ev)
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopped := make(chan []CodexModelInfo, 1)
		go func() { stopped <- o.getCodexModels(ctx) }()
		result := make(chan obj, 1)
		go func() {
			r, _ := o.HandleHook(t.Context(), HookEvent{ConversationID: testCoordID, Event: "PreInvocation"})
			result <- r
		}()
		synctest.Wait()
		cancel()
		if <-stopped != nil {
			t.Fatal("cancelled waiter received models")
		}
		close(release)
		if !strings.Contains(jsonString(<-result), "model") || len(o.getCodexModels(t.Context())) != 1 || calls != 2 {
			t.Fatal("duplicate discovery or lost result", calls)
		}
	})
}
