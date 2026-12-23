package main

import (
	"fmt"
	"testing"
	"testing/synctest"
)

func TestWaitAlwaysReturnsOnTheCurrentTurn(t *testing.T) {
	board := setupTestBoard(t)
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, board, nil, nil)
	defer c.Stop("done")
	c.threadID, c.turnID, c.cursor = "thread", "t1", 1
	for _, want := range []string{"finish_turn", "read_board"} {
		if want == "read_board" {
			seedPost(t, board, "gemini", "@codex next")
		}
		for _, id := range []string{"exec-1", "plain", ""} {
			v, err := c.execDynamicTool(t.Context(), obj{"threadId": "thread", "turnId": "t1", "callId": id, "tool": "swarm_wait", "arguments": obj{"since": 999}})
			if err != nil || v["next"] != want || c.Cursor() != 1 {
				t.Fatalf("%q: %v %v", id, v, err)
			}
		}
	}
}

func finishWaitTurn(c *codexClient, turn string) {
	c.handleNotification("turn/completed", obj{"threadId": "thread", "turn": obj{"id": turn, "status": "completed"}})
}

func TestFailedItemBeforeDispatch(t *testing.T) {
	for _, tool := range []string{"read_board", "post_message", "swarm_wait"} {
		t.Run(tool, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o, _ := setupOrchestrator(t, options{project: t.TempDir()})
				defer o.Close()
				c := o.getOrCreateCodexSlot("codex").client
				c.started, c.threadID, c.turnID, c.cursor = true, "thread", "t1", 1
				seedPost(t, o.board, "gemini", "@codex unseen")
				writes := 0
				c.stdin = testInput(func(b []byte) (int, error) { writes++; return len(b), nil })
				c.onNote = func(event string, _ ...any) {
					if event == "codex_tool" {
						toolReceipt(c, "t1", "exec-1", tool, false)
					}
				}
				c.spawnToolCall(0, obj{"threadId": "thread", "turnId": "t1", "callId": "exec-1", "tool": tool, "arguments": obj{"since": 1, "text": "cancelled"}})
				synctest.Wait()
				posts, missing := c.collectPosts(t.Context(), "t1", true)
				if len(posts) != 0 || missing != 0 || c.Cursor() != 1 || writes != 0 || o.board.UnreadMention("codex") != 2 || len(c.inFlight) != 0 {
					t.Fatalf("unexpected effect after failed %s: posts=%v missing=%d cursor=%d writes=%d", tool, posts, missing, c.Cursor(), writes)
				}
			})
		})
	}
}

func toolReceipt(c *codexClient, turn, call, tool string, success bool) {
	status := "completed"
	if !success {
		status = "failed"
	}
	c.handleNotification("item/completed", obj{"threadId": "thread", "turnId": turn, "item": obj{
		"type": "dynamicToolCall", "id": call, "tool": tool, "status": status, "success": success,
	}})
}

func spawnPost(c *codexClient, id int) {
	c.spawnToolCall(id, obj{"threadId": "thread", "turnId": "t1", "callId": fmt.Sprintf("p%d", id), "tool": "post_message", "arguments": obj{"text": fmt.Sprintf("post %d", id)}})
}
