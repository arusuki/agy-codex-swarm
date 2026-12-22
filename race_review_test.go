package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

func TestRosterSeparateWriters(t *testing.T) {
	if dir := os.Getenv("AGYCX_TEST_ROSTER_DIR"); dir != "" {
		store := NewBoardStore()
		store.Bind(dir)
		name := os.Getenv("AGYCX_TEST_MEMBER")
		for i := range 12 {
			if err := store.SyncMember(name, "codex-label", int64(i+1)); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "members.json")
	members := obj{}
	for _, name := range []string{"codex-a", "codex-b", "codex-c"} {
		members[name] = obj{"last_read_seq": 0, "desired_model": "native", "applied_model": "native"}
	}
	if err := os.WriteFile(file, []byte(jsonString(obj{"members": members})), 0600); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for name := range members {
		wg.Go(func() {
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestRosterSeparateWriters$")
			cmd.Env = append(os.Environ(), "AGYCX_TEST_ROSTER_DIR="+dir, "AGYCX_TEST_MEMBER="+name)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("%s: %v %s", name, err, out)
			}
		})
	}
	wg.Wait()
	_, got, err := readMembersFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for name := range members {
		m := got[name]
		if m.LastReadSeq != 12 || m.Model != "codex-label" || m.AppliedModel != "native" || m.DesiredModel != "native" {
			t.Errorf("member update lost: %+v", m)
		}
	}
}
