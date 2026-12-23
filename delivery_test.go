package main

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
)

type testInput func([]byte) (int, error)

func (f testInput) Write(b []byte) (int, error) { return f(b) }
func (testInput) Close() error                  { return nil }

func TestUndeliveredBoardReadSurvivesRestart(t *testing.T) {
	for _, mode := range []string{"resolved", "resolved-under-lock", "cancel-during-write", "failed-write"} {
		t.Run(mode, func(t *testing.T) {
			o, dir := setupOrchestrator(t, options{project: t.TempDir()})
			o.bindingDir = t.TempDir()
			seedPost(t, o.board, "gemini", "@codex unseen task")
			release := func() {}
			if mode == "resolved-under-lock" {
				release = holdRosterLock(t, dir)
			}
			c := o.getOrCreateCodexSlot("codex").client
			c.threadID, c.model, c.cursor = "thread", "model", 1
			if err := c.saveBinding(); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				defer o.Close()
				resolve := func() {
					c.handleNotification("serverRequest/resolved", obj{"requestId": "r"})
				}
				writes := 0
				c.stdin = testInput(func(b []byte) (int, error) {
					writes++
					if mode == "failed-write" {
						return 0, io.ErrClosedPipe
					}
					resolve()
					return len(b), nil
				})
				cancelEarly := mode == "resolved" || mode == "resolved-under-lock"
				c.onNote = func(event string, _ ...any) {
					if event == "codex_tool" && cancelEarly {
						resolve()
					}
				}
				c.spawnToolCall("r", obj{"threadId": "thread", "tool": "read_board", "arguments": obj{"since": 1}})
				synctest.Wait()
				if (writes == 0) != cancelEarly || c.Cursor() != 1 || o.board.UnreadMention("codex") != 2 {
					t.Fatalf("writes=%d cursor=%d unread=%d", writes, c.Cursor(), o.board.UnreadMention("codex"))
				}
			})
			release()
			restarted := NewOrchestrator(o.ctx, o.cancel, o.opts, o.brainDir, nil)
			defer restarted.Close()
			restarted.bindingDir = o.bindingDir
			restarted.BindCoordinator(testCoordID, "")
			if err := restarted.restoreWorkers(); err != nil {
				t.Fatal(err)
			}
			m, _ := restarted.board.Member("codex")
			rc := restarted.codexSlots["codex"].client
			if rc.Cursor() != 1 || m.LastReadSeq != 1 || restarted.board.UnreadMention("codex") != 2 {
				t.Fatalf("restored cursor=%d roster=%d unread=%d", rc.Cursor(), m.LastReadSeq, restarted.board.UnreadMention("codex"))
			}
		})
	}
}

func TestSteerSkipsDeliveredPages(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	defer o.Close()
	c := o.getOrCreateCodexSlot("codex").client
	c.threadID, c.turnID = "thread", "turn"
	seedPost(t, o.board, "gemini", "@codex page")
	seedPost(t, o.board, "gemini", "unread gap")
	seedPost(t, o.board, "gemini", "@codex sparse")
	read := func(args obj) {
		t.Helper()
		if _, err := c.execDynamicTool(context.Background(), obj{"threadId": "thread", "turnId": "turn", "tool": "read_board", "arguments": args}); err != nil {
			t.Fatal(err)
		}
	}
	read(obj{"since": 0, "limit": 2})
	read(obj{"since": 0, "seqs": []any{4}})
	writes := 0
	c.stdin = testInput(func([]byte) (int, error) {
		writes++
		return 0, io.ErrClosedPipe
	})
	// Native PostToolUse arrives after the worker has already read both mentions.
	for _, m := range o.board.mentionsSince(c.name, c.memberCID, 1) {
		c.steer(t.Context(), "turn", m)
	}
	if writes != 0 || c.Cursor() != 2 {
		t.Fatalf("duplicate steer or lost gap: writes=%d cursor=%d", writes, c.Cursor())
	}
	c.steer(t.Context(), "turn", BoardMessage{Seq: 3, Agent: "gemini"})
	if writes != 1 {
		t.Fatal("expected to attempt delivery of the unread gap")
	}
}

func TestReadItemDuringWrite(t *testing.T) {
	for _, mode := range []string{"failed", "completed", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				board := setupTestBoard(t)
				seedPost(t, board, "gemini", "@codex unseen")
				c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, board, nil, nil)
				defer c.Stop("done")
				c.started, c.threadID, c.turnID, c.cursor = true, "thread", "t1", 1
				c.stdin = testInput(func(b []byte) (int, error) {
					id := "read"
					if mode == "foreign" {
						id = "different"
					}
					toolReceipt(c, "t1", id, "read_board", mode == "completed")
					return len(b), nil
				})
				c.spawnToolCall("rpc", obj{"threadId": "thread", "turnId": "t1", "callId": "read", "tool": "read_board", "arguments": obj{"since": 1}})
				synctest.Wait()
				read := mode != "failed"
				if (c.Cursor() == 2) != read || (board.UnreadMention("codex") == 0) != read {
					t.Fatalf("cursor=%d unread=%d", c.Cursor(), board.UnreadMention("codex"))
				}
			})
		})
	}
}
