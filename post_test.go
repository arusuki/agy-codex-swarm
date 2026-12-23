package main

import (
	"context"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// Exercise the real hook/turn owner and JSON-RPC dispatcher. The app-server
// may issue tools or finish the entire turn before turn/start returns.
func TestPostReceiptsSurviveTurnCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o, _ := setupOrchestrator(t, options{project: t.TempDir()})
		defer o.Close()
		slot := o.getOrCreateCodexSlot("codex")
		c := slot.client
		c.started, c.threadID = true, "thread"
		var start int64
		writes := 0
		c.stdin = testInput(func(b []byte) (int, error) {
			var msg obj
			if err := json.Unmarshal(b, &msg); err != nil {
				return 0, err
			}
			if msg["method"] == "turn/start" {
				start, _ = toInt64(msg["id"])
			} else {
				if !strings.Contains(string(b), "queued") {
					t.Error("unexpected reply", string(b))
				}
				writes++
			}
			return len(b), nil
		})
		done := make(chan obj, 1)
		go func() {
			r, _ := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
			done <- r
		}()
		synctest.Wait()
		if !c.startingTurn || start == 0 {
			t.Fatal("missing turn/start")
		}
		for i := 1; i <= 3; i++ {
			spawnPost(c, i)
		}
		synctest.Wait()
		if writes != 3 || len(c.inFlight) != 0 {
			t.Fatal("RPC cleanup did not precede item receipts")
		}
		finishWaitTurn(c, "t1")
		c.deliverRPC(start, obj{"result": obj{"turn": obj{"id": "t1"}}})
		toolReceipt(c, "t1", "p3", "post_message", true)
		toolReceipt(c, "t1", "p2", "post_message", false)
		toolReceipt(c, "other", "p1", "post_message", true)
		toolReceipt(c, "t1", "p1", "read_board", true)
		c.handleNotification("item/completed", obj{"threadId": "other", "turnId": "t1", "item": obj{
			"type": "dynamicToolCall", "tool": "post_message", "id": "p1", "status": "failed",
		}})
		synctest.Wait()
		if len(done) != 0 || len(slot.outbox) != 0 {
			t.Fatal("released an unsettled batch")
		}
		toolReceipt(c, "t1", "p1", "post_message", true)
		if r := <-done; !strings.Contains(jsonString(r), "SWARM_BRIDGE_RELAY") ||
			!slices.Equal(slot.outbox, []string{"post 1", "post 3"}) || len(c.posts) != 0 {
			t.Fatalf("wrong receipt order or cancellation: %v %v", slot.outbox, r)
		}
	})
}

func TestPostWriteBoundary(t *testing.T) {
	for _, mode := range []string{"resolved-before", "failed-write", "resolved-then-success", "turn-then-success", "failed-after-turn", "success-before-return", "success-before-write-error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, setupTestBoard(t), nil, nil)
				defer c.Stop("done")
				c.started, c.threadID, c.turnID = true, "thread", "t1"
				resolve := func() { c.handleNotification("serverRequest/resolved", obj{"threadId": "thread", "requestId": 1}) }
				if mode == "resolved-before" {
					c.onNote = func(event string, _ ...any) {
						if event == "codex_tool" {
							resolve()
						}
					}
				}
				writes := 0
				c.stdin = testInput(func(b []byte) (int, error) {
					writes++
					switch mode {
					case "failed-write":
						return 0, io.ErrClosedPipe
					case "resolved-then-success":
						resolve()
					case "turn-then-success", "failed-after-turn":
						finishWaitTurn(c, "t1")
					case "success-before-return", "success-before-write-error":
						toolReceipt(c, "t1", "p1", "post_message", true)
						finishWaitTurn(c, "t1")
						if mode == "success-before-write-error" {
							return len(b), io.ErrClosedPipe
						}
					}
					return len(b), nil
				})
				spawnPost(c, 1)
				synctest.Wait()
				if (writes == 0) != (mode == "resolved-before") {
					t.Fatal("wrong number of replies", writes)
				}
				success := strings.Contains(mode, "success")
				if !strings.HasPrefix(mode, "success-before-") {
					// A spurious success cannot restore a discarded post.
					toolReceipt(c, "t1", "p1", "post_message", mode != "failed-after-turn")
				}
				before := time.Now()
				posts, missing := c.collectPosts(t.Context(), "t1", true)
				if missing != 0 || (len(posts) == 1) != success || !time.Now().Equal(before) {
					t.Fatalf("posts=%v missing=%d elapsed=%v", posts, missing, time.Since(before))
				}
			})
		})
	}
}

func TestPostSettlementBounded(t *testing.T) {
	for _, mode := range []string{"timeout", "hook", "exit", "interrupt", "worker"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, setupTestBoard(t), nil, nil)
				if mode != "exit" {
					defer c.Stop("done")
				}
				c.started, c.threadID, c.turnID = true, "thread", "t1"
				c.stdin = testInput(func(b []byte) (int, error) { return len(b), nil })
				for i := 1; i <= 3; i++ {
					spawnPost(c, i)
				}
				synctest.Wait()
				toolReceipt(c, "t1", "p2", "post_message", true)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				before := time.Now()
				done := make(chan struct{})
				go func() {
					defer close(done)
					posts, missing := c.collectPosts(ctx, "t1", mode != "interrupt")
					wantMissing := 0
					if mode == "timeout" || mode == "exit" {
						wantMissing = 2
					}
					if !slices.Equal(posts, []string{"post 2"}) || missing != wantMissing {
						t.Errorf("posts=%v missing=%d", posts, missing)
					}
				}()
				synctest.Wait()
				switch mode {
				case "hook":
					cancel()
				case "worker":
					c.cancel()
				case "exit":
					close(c.done)
					defer c.cancel()
				}
				<-done
				elapsed := time.Since(before)
				if mode == "timeout" && elapsed != postReceiptTimeout || mode != "timeout" && elapsed != 0 {
					t.Fatal("unexpected wait", elapsed)
				}
				toolReceipt(c, "t1", "p1", "post_message", true)
				if len(c.posts) != 0 {
					t.Fatal("late item revived expired batch")
				}
			})
		})
	}
}

func TestPostReceiptStatuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, setupTestBoard(t), nil, nil)
		defer c.Stop("done")
		c.started, c.threadID, c.turnID = true, "thread", "t1"
		c.stdin = testInput(func(b []byte) (int, error) { return len(b), nil })
		for i := 1; i <= 4; i++ {
			spawnPost(c, i)
		}
		synctest.Wait()
		receipt := func(call, status string) {
			c.handleNotification("item/completed", obj{"threadId": "thread", "turnId": "t1", "item": obj{
				"type": "dynamicToolCall", "tool": "post_message", "id": call, "status": status,
			}})
		}
		receipt("p1", "cancelled")
		receipt("p2", "declined")
		receipt("p3", "")
		receipt("p4", "inProgress")
		for _, id := range []string{"p3", "p4"} {
			receipt(id, "completed")
		}
		before := time.Now()
		posts, missing := c.collectPosts(t.Context(), "t1", true)
		if !slices.Equal(posts, []string{"post 3", "post 4"}) || missing != 0 || !time.Now().Equal(before) {
			t.Fatalf("posts=%v missing=%d elapsed=%v", posts, missing, time.Since(before))
		}
	})
}

func TestMissingReceiptNotifiesCoordinator(t *testing.T) {
	for _, mode := range []string{"only-missing", "mixed", "stale"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o, _ := setupOrchestrator(t, options{project: t.TempDir()})
				defer o.Close()
				slot := o.getOrCreateCodexSlot("codex")
				c := slot.client
				c.started, c.threadID = true, "thread"
				c.stdin = testInput(func(b []byte) (int, error) {
					var m obj
					if err := json.Unmarshal(b, &m); err != nil {
						return 0, err
					}
					if m["method"] == "turn/start" {
						id, _ := toInt64(m["id"])
						c.deliverRPC(id, obj{"result": obj{"turn": obj{"id": "t1"}}})
					}
					return len(b), nil
				})
				hook := func(event, tool string) obj {
					ev := HookEvent{Event: event, ConversationID: testCodexID}
					ev.ToolCall.Name, ev.ToolCall.ID = tool, "native"
					r, _ := o.HandleHook(t.Context(), ev)
					return r
				}
				done := make(chan obj, 1)
				go func() { done <- hook("PreInvocation", "") }()
				synctest.Wait()
				spawnPost(c, 1)
				spawnPost(c, 2)
				if mode == "mixed" {
					spawnPost(c, 3)
				}
				synctest.Wait()
				if mode == "mixed" {
					toolReceipt(c, "t1", "p3", "post_message", true)
				}
				finishWaitTurn(c, "t1")
				synctest.Wait()
				if mode == "stale" {
					hook("Stop", "")
				}
				resp := <-done // advance virtual time through the receipt deadline
				notice := o.injectNoticeNext
				if mode == "stale" {
					if resp != nil || len(slot.outbox) != 0 || !strings.Contains(notice, "Withheld 2") {
						t.Fatalf("stale relay or missing fallback: %v %v %q", resp, slot.outbox, notice)
					}
					return
				}
				if !strings.Contains(jsonString(resp), "SWARM_BRIDGE_RELAY") || notice != "" {
					t.Fatalf("expected native relay only: %v %q", resp, notice)
				}
				if mode == "mixed" {
					if len(slot.outbox) != 2 || slot.outbox[0] != "post 3" {
						t.Fatal("confirmed post must precede notice", slot.outbox)
					}
					hook("PreToolUse", "post_message")
					seedPost(t, o.board, "codex", "post 3")
					hook("PostToolUse", "post_message")
					hook("PostInvocation", "")
					hook("PreInvocation", "")
				}
				r := hook("PreToolUse", "post_message")
				text := r["overwrite"].(obj)["text"].(string)
				if !strings.HasPrefix(text, "@coordinator [codex:codex] Withheld 2") ||
					strings.Contains(text, "post 1") || strings.Contains(text, "post 2") {
					t.Fatalf("unsafe or missing notice: %q", text)
				}
				seedPost(t, o.board, "codex", text)
				hook("PostToolUse", "post_message")
				hook("PostInvocation", "")
				if o.board.UnreadMention("coordinator") != o.board.Head() || len(slot.outbox) != 0 || slot.phase != phaseParking {
					t.Fatal("notice did not finish the relay with a native coordinator mention")
				}
			})
		})
	}
}
