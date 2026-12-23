package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestReviewParallelMembers(t *testing.T) {
	store := NewBoardStore()
	dir := t.TempDir()
	store.Bind(dir)
	const count = 8
	members := obj{}
	for i := 0; i < count; i++ {
		members[fmt.Sprintf("codex-%d", i)] = obj{"last_read_seq": 0}
	}
	if err := os.WriteFile(filepath.Join(dir, "members.json"), []byte(jsonString(obj{"members": members})), 0600); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	var wg sync.WaitGroup
	for k := range members {
		wg.Go(func() {
			<-ready
			if err := store.SyncMember(k, "gpt-5.4", 42); err != nil {
				t.Error(err)
			}
		})
	}
	close(ready)
	wg.Wait()
	_, updated, err := readMembersFile(filepath.Join(dir, "members.json"))
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for _, m := range updated {
		if m.LastReadSeq == 42 {
			got++
		}
	}
	if got != count {
		t.Errorf("SyncMember success for %d workers; only %d persisted", count, got)
	}
}

func TestReviewParallelFallback(t *testing.T) {
	// Previously eight simultaneous fallbacks all allocated seq 2. No fallback
	// may allocate a native sequence now, and every unsent post must survive.
	o, dir := setupOrchestrator(t, options{})
	const count = 8
	ready := make(chan struct{})
	var wg sync.WaitGroup
	for i := range count {
		name := fmt.Sprintf("codex-%d", i)
		slot := o.getOrCreateCodexSlot(name)
		slot.phase, slot.relayRetries, slot.outbox = phaseRelaying, 2, []string{"hi"}
		wg.Go(func() {
			<-ready
			o.handleCodexPostInvocation(name)
			if len(slot.outbox) != 1 {
				t.Errorf("lost queued message for %s", name)
			}
		})
	}
	close(ready)
	wg.Wait()
	msgs, err := readBoardFile(filepath.Join(dir, "board.jsonl"))
	if err != nil || len(msgs) != 1 || msgs[0].Seq != 1 {
		t.Fatalf("unexpected fallback writes: %v %v", msgs, err)
	}
}

func TestReviewPagination(t *testing.T) {
	store := setupTestBoard(t)
	for i := 2; i <= 21; i++ {
		text := "anything"
		if i == 21 {
			text = "@codex urgent!"
		}
		seedPost(t, store, "gemini", text)
	}
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, store, nil, nil)
	defer c.Stop("test")
	c.threadID = "t"
	got, err := c.execDynamicTool(t.Context(), obj{"threadId": "t", "tool": "read_board", "arguments": obj{"since": 0}})
	if err != nil {
		t.Fatal(err)
	}
	m, _ := store.Member("codex")
	msgs := got["messages"].([]BoardMessage)
	if m.LastReadSeq > msgs[len(msgs)-1].Seq || store.UnreadMention("codex") == 0 {
		t.Errorf("read returned seq %d..%d; head %v; cursor %d; last_read_seq=%d; latest unread @codex=%d", msgs[0].Seq, msgs[len(msgs)-1].Seq, got["head"], c.Cursor(), m.LastReadSeq, store.UnreadMention("codex"))
	}
}

func TestReviewPostFailure(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	slot := o.getOrCreateCodexSlot("codex")
	slot.phase = phaseRelaying
	slot.outbox = []string{"@gemini result"}
	ev := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	ev.ToolCall.Name = "post_message"
	ev.ToolCall.ID = "call-1"
	resp, _ := o.HandleHook(t.Context(), ev)
	ev.ToolCall.Args = resp["overwrite"].(obj)
	ev.Event = "PostToolUse"
	ev.Error = "failed to append"
	o.HandleHook(t.Context(), ev)
	end, _ := o.HandleHook(t.Context(), HookEvent{Event: "PostInvocation", ConversationID: testCodexID})
	if len(slot.outbox) == 0 {
		t.Errorf("error=%q; outbox=%v; head=%d; returned=%v", ev.Error, slot.outbox, o.board.Head(), end)
	}
}

func TestReviewSecondWait(t *testing.T) {
	store := setupTestBoard(t)
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, store, nil, nil)
	defer c.Stop("test")
	c.threadID, c.turnID = "thr", "turn"
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	done := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := c.execDynamicTool(ctx, obj{"threadId": "thr", "turnId": "turn", "tool": "swarm_wait", "arguments": obj{"since": 1}})
			done <- err
		}()
		select {
		case <-c.pauseCh:
		case err := <-done:
			if err != nil && ctx.Err() == nil {
				return
			} // Explicitly rejecting an overlapping wait is valid.
			t.Fatalf("wait exited before wake: %v", err)
		case <-ctx.Done():
			t.Fatal("no pause notification or explicit error")
		}
	}
	c.mu.Lock()
	ch := c.wait.resume
	c.wait = nil
	c.mu.Unlock()
	ch <- 2
	for range 2 {
		if err := <-done; err != nil {
			t.Errorf("unresolved wait: %v", err)
		}
	}
}

func TestSparseReadAndQueuedPost(t *testing.T) {
	store := setupTestBoard(t)
	seedPost(t, store, "gemini", "@codex do this")
	seedPost(t, store, "gemini", "other")
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, store, nil, nil)
	defer c.Stop("test")
	c.threadID = "thr"
	call := func(name string, args obj) obj {
		t.Helper()
		v, err := c.execDynamicTool(t.Context(), obj{"threadId": "thr", "tool": name, "arguments": args})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	post := call("post_message", obj{"text": "queued"})
	if post["status"] != "queued" || post["seq"] != nil {
		t.Fatal(post)
	}
	page := call("read_board", obj{"since": 0, "seqs": []any{1, 3}})
	if page["head"] != int64(3) || page["next_since"] != int64(1) || store.UnreadMention("codex") != 2 {
		t.Fatal(page)
	}
	wait := call("swarm_wait", obj{"since": 999})
	if wait["next_since"] != int64(1) || c.Cursor() != 1 {
		t.Fatal(wait)
	}
	page = call("read_board", obj{"since": 1, "limit": 1})
	if c.Cursor() != 3 || store.UnreadMention("codex") != 0 || page["next_since"] != int64(2) || page["has_more"] != true {
		t.Fatal(page)
	}
}

func TestCodexToCodexSteeringAndReconciliation(t *testing.T) {
	o, dir := setupOrchestrator(t, options{codex: makeMockCodexScript(t, "steer"), project: t.TempDir()})
	defer o.Close()
	file := filepath.Join(dir, "members.json")
	members := o.board.Members()
	members["codex-b"] = MemberSnapshot{ConversationID: "44444444-4444-4444-8444-444444444444", Role: "worker"}
	if err := os.WriteFile(file, []byte(jsonString(obj{"members": members})), 0600); err != nil {
		t.Fatal(err)
	}
	if err := o.board.Refresh(); err != nil {
		t.Fatal(err)
	}
	receiver := o.getOrCreateCodexSlot("codex-b")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan []string, 1)
	go func() {
		out, _, _, _ := receiver.client.RunOrResumeTurn(ctx)
		done <- out
	}()
	for {
		_, _, _, active, _ := receiver.client.Stats()
		if active && receiver.client.Cursor() == 1 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("receiver failed to start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	sender := o.getOrCreateCodexSlot("codex")
	sender.phase = phaseRelaying
	msg := "@codex-b cross-worker steer"
	sender.outbox = []string{msg}
	ev := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	ev.ToolCall.Name = "post_message"
	ev.ToolCall.ID = "expected"
	o.HandleHook(ctx, ev)
	ev.Event = "PostToolUse"
	ev.ToolCall.ID = "wrong"
	o.HandleHook(ctx, ev)
	if len(sender.outbox) != 1 {
		t.Fatal("unrelated receipt drained queue")
	}
	seedPost(t, o.board, "codex", msg)
	ev.ToolCall.ID = "expected"
	ev.Error = "late failure after native commit"
	o.HandleHook(ctx, ev)
	if len(sender.outbox) != 0 {
		t.Fatal("committed post would be duplicated")
	}
	select {
	case got := <-done:
		if len(got) != 1 || got[0] != "@gemini received steer!" {
			t.Fatalf("bad cross-worker steer: %v", got)
		}
	case <-ctx.Done():
		t.Fatal("steer missed")
	}
}

func TestSteerAfterUnreadGap(t *testing.T) {
	store := setupTestBoard(t)
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, store, nil, nil)
	defer c.Stop("test")
	c.markReadLocked(1)
	c.markReadLocked(3)
	c.steeredSeq, c.steeredPending = 3, 1
	if c.ConsumeSteeredWake(3) {
		t.Fatal("steering seq 3 swallowed unread seq 2")
	}
	c.markReadLocked(2)
	if !c.ConsumeSteeredWake(3) {
		t.Fatal("failed to deduplicate after the gap was read")
	}
}

func TestSwitchTargetsExplicitMemberOnly(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	one := o.getOrCreateCodexSlot("codex")
	other := o.getOrCreateCodexSlot("codex-1")
	ev := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	ev.ToolCall.Name = "swarm"
	ev.ToolCall.ID = "switch-one"
	ev.ToolCall.Args = obj{"action": "model", "name": "codex", "model": "model-new:low"}
	o.HandleHook(t.Context(), ev)
	ev.Event = "PostToolUse"
	o.HandleHook(t.Context(), ev)
	if one.client.ModelLabel() != "model-new (low)" || other.client.ModelLabel() != "gpt-5.4" {
		t.Fatal("model switch crossed worker boundary")
	}
	ev.Event = "PreToolUse"
	ev.ToolCall.ID = "workers"
	ev.ToolCall.Args = obj{"action": "add", "name": "codex-team", "n": 2, "model": "model-pair:high"}
	o.HandleHook(t.Context(), ev)
	ev.Event = "PostToolUse"
	o.HandleHook(t.Context(), ev)
	if o.getOrCreateCodexSlot("codex-team-1").client.ModelLabel() != "model-pair (high)" {
		t.Fatal("copy group lost requested model")
	}
}
