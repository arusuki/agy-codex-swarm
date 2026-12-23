package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
)

func waitParams(call string) obj {
	return obj{"threadId": "thread", "turnId": "t1", "callId": call, "tool": "swarm_wait", "arguments": obj{"since": 1}}
}

func failWait(c *codexClient, turn, call string) {
	c.handleNotification("item/completed", obj{"threadId": "thread", "turnId": turn, "item": obj{
		"type": "dynamicToolCall", "tool": "swarm_wait", "id": call, "status": "failed", "success": false,
	}})
}

func finishWaitTurn(c *codexClient, turn string) {
	c.handleNotification("turn/completed", obj{"threadId": "thread", "turn": obj{"id": turn, "status": "completed"}})
}

// Notification ordering must also work for opaque call IDs. A tool can be
// cancelled before its goroutine starts, while parked, or after the turn ends.
func TestWaitCancellationOwnership(t *testing.T) {
	board := setupTestBoard(t)
	synctest.Test(t, func(t *testing.T) {
		c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, board, nil, nil)
		defer c.Stop("done")
		c.started, c.threadID, c.turnID = true, "thread", "t1"
		writes := 0
		c.stdin = testInput(func(p []byte) (int, error) { writes++; return len(p), nil })

		// A failed item while prepareTool is still in progress must prevent
		// registration of its wait, even when no RPC resolution follows.
		c.onNote = func(event string, _ ...any) {
			if event == "codex_tool" {
				failWait(c, "t1", "early")
			}
		}
		c.spawnToolCall(0, waitParams("early"))
		synctest.Wait()
		c.onNote = nil
		if c.wait != nil || len(c.inFlight) != 0 || writes != 0 {
			t.Fatal("cancelled call parked or replied")
		}

		for i := range 20 {
			id := fmt.Sprintf("cell-%d", i)
			c.spawnToolCall(i, waitParams(id))
			synctest.Wait()
			failWait(c, "t1", "other")
			failWait(c, "old", id)
			if c.wait == nil || c.wait.params["callId"] != id {
				t.Fatal("unrelated cancellation removed current wait")
			}
			if i%2 == 0 {
				failWait(c, "t1", id)
			} else {
				c.handleNotification("serverRequest/resolved", obj{"threadId": "thread", "requestId": i})
			}
			// Do not wait for goroutine cleanup before issuing the next call.
			if c.wait != nil {
				t.Fatal("cancellation left wait registered")
			}
		}
		done := make(chan turnPause, 1)
		go func() {
			ev, _ := c.awaitPause(t.Context(), "t1")
			done <- ev
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("stale wait notification released the hook")
		default:
		}
		finishWaitTurn(c, "t1")
		if ev := <-done; ev.kind != pauseTurnDone || writes != 0 {
			t.Fatalf("completion lost or cancelled tool replied: %+v, writes=%d", ev, writes)
		}
	})
}

func TestWakeAfterBackgroundWait(t *testing.T) {
	for _, mode := range []string{"cancel-first", "complete-first", "still-active"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o, _ := setupOrchestrator(t, options{project: t.TempDir()})
				defer o.Close()
				slot := o.getOrCreateCodexSlot("codex")
				c := slot.client
				c.started, c.threadID, c.cursor = true, "thread", 1
				starts, replies, steers := 0, 0, 0
				c.stdin = testInput(func(p []byte) (int, error) {
					var m obj
					if err := json.Unmarshal(p, &m); err != nil {
						return 0, err
					}
					id, _ := toInt64(m["id"])
					switch m["method"] {
					case "turn/start":
						starts++
						c.deliverRPC(id, obj{"result": obj{"turn": obj{"id": fmt.Sprintf("t%d", starts)}}})
						if starts == 2 {
							finishWaitTurn(c, "t2")
						}
					case "turn/steer":
						steers++
						c.deliverRPC(id, obj{"result": obj{"turnId": "t1"}})
					default:
						replies++
					}
					return len(p), nil
				})
				hook := func(name, tool string) obj {
					ev := HookEvent{Event: name, ConversationID: testCodexID}
					ev.ToolCall.Name, ev.ToolCall.ID = tool, "native"
					r, _ := o.HandleHook(t.Context(), ev)
					return r
				}
				pre := func() <-chan obj {
					ch := make(chan obj, 1)
					go func() { ch <- hook("PreInvocation", "") }()
					synctest.Wait()
					return ch
				}
				first := pre()
				c.spawnToolCall("rpc", waitParams("cell"))
				if !strings.Contains(jsonString(<-first), "SWARM_BRIDGE_PARK") {
					t.Fatal("initial wait did not park")
				}
				hook("PreToolUse", "swarm_wait")
				hook("PostToolUse", "swarm_wait")
				hook("PostInvocation", "")
				hook("Stop", "")

				if mode != "complete-first" {
					failWait(c, "t1", "cell")
				}
				for _, text := range []string{"release", "done"} {
					params := obj{"threadId": "thread", "turnId": "t1", "tool": "post_message", "arguments": obj{"text": text}}
					if post, err := c.execDynamicTool(t.Context(), params); err != nil || post["status"] != "queued" {
						t.Fatal(post, err)
					}
				}
				if mode != "still-active" {
					finishWaitTurn(c, "t1")
				}
				if mode == "complete-first" {
					failWait(c, "t1", "cell")
				}
				synctest.Wait()
				if c.wait != nil || len(c.inFlight) != 0 {
					t.Fatal("wait survived cancellation")
				}
				seedPost(t, o.board, "gemini", "@codex new work")
				for _, text := range []string{"release", "done"} {
					if r := <-pre(); !strings.Contains(jsonString(r), "SWARM_BRIDGE_RELAY") || starts != 1 {
						t.Fatalf("expected backlog before starting more work: %v", r)
					}
					r := hook("PreToolUse", "post_message")
					if r["overwrite"].(obj)["text"] != text {
						t.Fatal(r)
					}
					seedPost(t, o.board, "codex", text)
					hook("PostToolUse", "post_message")
					hook("PostInvocation", "")
				}
				second := pre()
				if mode == "still-active" {
					if starts != 1 || c.turnID != "t1" || steers != 1 {
						t.Fatal("mention must reach the active turn exactly once")
					}
					finishWaitTurn(c, "t1")
				} else if starts != 2 {
					t.Fatal("relay consumed the mention without starting a new turn")
				}
				if r := <-second; !strings.Contains(jsonString(r), "SWARM_BRIDGE_PARK") ||
					replies != 0 || len(slot.outbox) != 0 || len(c.outbox) != 0 {
					t.Fatalf("wake failed or stale wait replied: %v, replies=%d", r, replies)
				}
			})
		})
	}
}
