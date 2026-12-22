package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// Hold the exact directory used by the production writer in another process.
// The pipe handshake ensures the lock is already owned before a hook runs.
func TestRosterLockHolder(t *testing.T) {
	dir := os.Getenv("AGYCX_LOCK_TEST_DIR")
	if dir == "" {
		return
	}
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	fmt.Println("locked")
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}

func holdRosterLock(t *testing.T, dir string) func() {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The release cleanup must run before the subprocess is canceled.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRosterLockHolder$")
	cmd.Env = append(os.Environ(), "AGYCX_LOCK_TEST_DIR="+dir)
	cmd.Stderr = os.Stderr
	w, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	r, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	release := sync.OnceFunc(func() {
		_ = w.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("lock holder: %v", err)
		}
	})
	t.Cleanup(release)
	if line, err := bufio.NewReader(r).ReadString('\n'); err != nil || line != "locked\n" {
		t.Fatalf("lock holder failed to start: %q %v", line, err)
	}
	return release
}

func TestReadBoardSurvivesRosterContention(t *testing.T) {
	store := setupTestBoard(t)
	seedPost(t, store, "gemini", "@codex read me")
	release := holdRosterLock(t, store.Dir())
	c := newCodexClient(t.Context(), "codex", parseModelSpec("old"), options{}, store, nil, nil)
	defer c.Stop("done")
	c.threadID = "t"
	ret, err := c.execDynamicTool(t.Context(), obj{"threadId": "t", "tool": "read_board", "arguments": obj{"since": 0}})
	if err != nil || ret["next_since"] != int64(2) || c.Cursor() != 2 {
		t.Fatalf("read failed while locked: %v %v", ret, err)
	}
	// Exceed all five attempts of the old 225ms retry loop. A normal refresh
	// must not reintroduce an already delivered mention while still locked.
	time.Sleep(350 * time.Millisecond)
	if err := store.Refresh(); err != nil {
		t.Fatal(err)
	}
	if got := store.UnreadMention("codex"); got != 0 {
		t.Fatalf("already delivered message %d reported unread", got)
	}
	seedPost(t, store, "gemini", "@codex still unread")
	if got := store.UnreadMention("codex"); got != 3 {
		t.Fatalf("new mention hidden: %d", got)
	}
	path := filepath.Join(store.Dir(), "members.json")
	_, m, err := readMembersFile(path)
	if err != nil || m["codex"].LastReadSeq != 0 {
		t.Fatalf("lock bypassed: %v %v", m, err)
	}
	release()
	// Observe only the file. No further hook or explicit sync may be needed.
	deadline := time.Now().Add(4 * time.Second)
	for {
		_, m, err = readMembersFile(path)
		if err == nil && m["codex"].LastReadSeq == 2 && m["codex"].Model == "old" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pending projection was lost: %v %v", m, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := store.UnreadMention("codex"); got != 3 {
		t.Fatalf("wrong unread after flush: %d", got)
	}
}

func TestSyncMemberWaitsForRosterLock(t *testing.T) {
	s := setupTestBoard(t)
	release := holdRosterLock(t, s.Dir())
	done := make(chan error, 1)
	go func() { done <- s.SyncMember("codex", "new", 1) }()
	select {
	case err := <-done:
		t.Fatalf("returned before lock release: %v", err)
	case <-time.After(350 * time.Millisecond):
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("writer did not resume")
	}
	m, _ := s.Member("codex")
	if m.Model != "new" || m.LastReadSeq != 1 {
		t.Fatalf("returned before commit: %+v", m)
	}
}

func awaitRosterUpdate(t *testing.T, u *rosterUpdate) error {
	t.Helper()
	select {
	case <-u.done:
		return u.err
	case <-time.After(4 * time.Second):
		t.Fatal("roster writer stalled")
		return nil
	}
}

func TestRosterRecoversPartialSnapshot(t *testing.T) {
	s := setupTestBoard(t)
	seedPost(t, s, "gemini", "@codex read me")
	path := filepath.Join(s.Dir(), "members.json")
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(path, []byte("{")); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		defer s.Close()
		u := s.projectMember(rosterKey{"codex", testCodexID}, "new", 2, nil)
		time.Sleep(110 * time.Millisecond)
		if got := s.UnreadMention("codex"); got != 0 {
			t.Fatalf("forgot delivered mention %d while retrying", got)
		}
		if err := atomicWriteFile(path, original); err != nil {
			t.Fatal(err)
		}
		if err := awaitRosterUpdate(t, u); err != nil {
			t.Fatal(err)
		}
		if m, _ := s.Member("codex"); m.Model != "new" || m.LastReadSeq != 2 {
			t.Fatalf("lost pending update: %+v", m)
		}
	})
}

func TestRosterCoalescesAndRevalidatesPendingMembers(t *testing.T) {
	o, dir := setupOrchestrator(t, options{})
	defer o.Close()
	s := o.board
	release := holdRosterLock(t, dir)
	u := s.projectMember(rosterKey{"codex", testCodexID}, "old", 8, nil)
	for i := range 50 {
		if next := s.projectMember(rosterKey{"codex", testCodexID}, "new", int64(i%5), nil); next != u {
			t.Fatal("duplicate queue entry")
		}
	}
	s.projectMember(rosterKey{"codex", testCodexID}, "", 2, nil)
	replaced := s.projectMember(rosterKey{"codex-old", testGemID}, "stale", 77, nil)
	killed := s.projectMember(rosterKey{"codex-dead", testCoordID}, "stale", 77, nil)
	// Simulate agy replacing its native roster without taking our lock.
	members := s.Members()
	live := members["codex"]
	live.AppliedModel = "new-native-model"
	live.LastReadSeq = 6
	members["codex"] = live
	members["codex-old"] = MemberSnapshot{ConversationID: "replacement", Model: "untouched"}
	members["codex-dead"] = MemberSnapshot{ConversationID: testCoordID, Killed: true, Model: "untouched"}
	replaceRoster(t, o, members)
	release()
	if err := awaitRosterUpdate(t, u); err != nil {
		t.Fatal(err)
	}
	if err := awaitRosterUpdate(t, replaced); err == nil {
		t.Fatal("stale CID accepted")
	}
	if err := awaitRosterUpdate(t, killed); err != nil {
		t.Fatal(err)
	}
	_, got, err := readMembersFile(filepath.Join(dir, "members.json"))
	if err != nil {
		t.Fatal(err)
	}
	if m := got["codex"]; m.Model != "new" || m.LastReadSeq != 8 || m.AppliedModel != "new-native-model" {
		t.Fatalf("bad merge: %+v", m)
	}
	for _, name := range []string{"codex-old", "codex-dead"} {
		if m := got[name]; m.Model != "untouched" || m.LastReadSeq != 0 {
			t.Fatalf("changed stale or killed member: %+v", m)
		}
	}
}

func TestRosterCloseReleasesWaiters(t *testing.T) {
	s := setupTestBoard(t)
	release := holdRosterLock(t, s.Dir())
	u := s.projectMember(rosterKey{"codex", testCodexID}, "never", 3, nil)
	if err := s.Close(); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("missing flush error: %v", err)
	}
	if err := awaitRosterUpdate(t, u); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal(err)
	}
	release()
	if err := s.SyncMember("codex", "never", 4); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("late write: %v", err)
	}
	_, members, err := readMembersFile(filepath.Join(s.Dir(), "members.json"))
	if err != nil || members["codex"].LastReadSeq != 0 {
		t.Fatalf("unexpected write after close: %v %v", members, err)
	}
}

func TestRosterRestoresReadAfterShutdownUnderLock(t *testing.T) {
	o, dir := setupOrchestrator(t, options{project: t.TempDir()})
	o.bindingDir = t.TempDir()
	seedPost(t, o.board, "gemini", "@codex read me")
	release := holdRosterLock(t, dir)
	c := o.getOrCreateCodexSlot("codex").client
	c.threadID, c.model, c.cursor = "thread-a", "model-a", 2
	c.syncRoster(c.ModelLabel(), c.Cursor())
	o.Close()
	release()
	path := filepath.Join(dir, "members.json")
	if _, m, err := readMembersFile(path); err != nil || m["codex"].LastReadSeq != 1 {
		t.Fatalf("shutdown bypassed the lock: %v %v", m, err)
	}

	restarted := NewOrchestrator(o.ctx, o.cancel, o.opts, o.brainDir, nil)
	defer restarted.Close()
	restarted.bindingDir = o.bindingDir
	restarted.BindCoordinator(testCoordID, "")
	if err := restarted.restoreWorkers(); err != nil {
		t.Fatal(err)
	}
	_, m, err := readMembersFile(path)
	if err != nil || m["codex"].LastReadSeq != 2 || m["codex"].Model != "model-a" {
		t.Fatalf("missing replay from verified binding: %v %v", m, err)
	}
}
