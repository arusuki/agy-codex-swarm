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

func TestReviewSecondWait(t *testing.T) {
	store := setupTestBoard(t)
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{}, store, nil, nil)
	defer c.Stop("test")
	c.threadID = "thr"
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	done := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := c.execDynamicTool(ctx, obj{"threadId": "thr", "tool": "swarm_wait", "arguments": obj{"since": 1}})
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
	ch := c.waitResume
	c.waitResume = nil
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
