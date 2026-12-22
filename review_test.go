package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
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
