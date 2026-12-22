package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestIsCodexMember(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"codex", true},
		{"codex-1", true},
		{"codex-reviewer", true},
		{"gemini", false},
		{"coordinator", false},
		{"codex2", false},
		{"my-codex", false},
	} {
		if got := IsCodexMember(tc.name); got != tc.want {
			t.Errorf("IsCodexMember(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMatchesMention(t *testing.T) {
	cases := []struct {
		text, member string
		want         bool
	}{
		{"@codex please check", "codex", true},
		{"Hello @CODEX!", "codex", true},
		{"请@codex，检查一下", "codex", true},
		{"(@codex) ok", "codex", true},
		{"@all status check", "codex", true},
		{"@codex review", "codex-1", true}, // copy-group prefix matches <prefix>-<digits>
		{"@codex-1 review", "codex-1", true},
		{"@codex review", "codex-dev", false}, // non-numeric suffix is not a copy-group
		{"user@codex", "codex", false},
		{"a.b@codex", "codex", false},
		{"@@codex", "codex", false},
		{"@codex2", "codex", false},
		{"@codex_dev", "codex", false},
		{"@codex-1", "codex", false},
		{"", "codex", false},
	}
	for _, tc := range cases {
		if got := MatchesMention(tc.text, tc.member); got != tc.want {
			t.Errorf("MatchesMention(%q, %q) = %v, want %v", tc.text, tc.member, got, tc.want)
		}
	}
}

func TestBoardStoreReadSyncFallback(t *testing.T) {
	dir := t.TempDir()
	store := NewBoardStore()
	store.Bind(dir)

	// Seed native-style members.json with extra unknown fields that must be preserved.
	membersDoc := obj{
		"title":       "Native Swarm",
		"custom_meta": "keep-me",
		"members": obj{
			"coordinator": obj{
				"conversation_id": "11111111-1111-4111-8111-111111111111",
				"role":            "coordinator",
				"phase":           "RUNNING",
				"last_read_seq":   1,
			},
			"codex": obj{
				"conversation_id": "22222222-2222-4222-8222-222222222222",
				"role":            "worker",
				"phase":           "RUNNING",
				"wake_mode":       "mentions",
				"last_read_seq":   1,
				"agy_internal":    "preserve-this",
				"applied_model":   "relay-id", "desired_model": "relay-id",
			},
			"gemini": obj{
				"conversation_id": "33333333-3333-4333-8333-333333333333",
				"role":            "worker",
				"phase":           "RUNNING",
				"last_read_seq":   1,
			},
		},
	}
	if err := os.WriteFile(filepath.Join(dir, "members.json"), []byte(jsonString(membersDoc)), 0600); err != nil {
		t.Fatal(err)
	}

	boardLines := `{"seq":1,"agent":"coordinator","text":"@codex initial brief","time":"2026-12-22 09:00:00","kind":"brief"}` + "\n" +
		`{"seq":2,"agent":"gemini","text":"@codex please inspect main.go","time":"2026-12-22 09:00:05"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "board.jsonl"), []byte(boardLines), 0600); err != nil {
		t.Fatal(err)
	}

	if err := store.Refresh(); err != nil {
		t.Fatal(err)
	}
	if store.Head() != 2 || store.Title() != "Native Swarm" {
		t.Fatalf("head=%d title=%q", store.Head(), store.Title())
	}
	if role, ok := store.RoleOf("22222222-2222-4222-8222-222222222222"); !ok || role != "codex" {
		t.Fatalf("RoleOf=%q %v", role, ok)
	}
	if unread := store.UnreadMention("codex"); unread != 2 {
		t.Fatalf("UnreadMention(codex) = %d, want 2", unread)
	}

	msgs, head := store.ReadFor(1, 20, nil)
	if head != 2 || len(msgs) != 1 || msgs[0].Seq != 2 {
		t.Fatalf("committed page mismatch: head=%d msgs=%+v", head, msgs)
	}

	// SyncMember updates model + last_read_seq while preserving unknown fields.
	if err := store.SyncMember("codex", "gpt-5.4", 2); err != nil {
		t.Fatal(err)
	}
	// Monotonic cursor: smaller last_read_seq must not regress.
	if err := store.SyncMember("codex", "gpt-5.4", 1); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "members.json"))
	if err != nil {
		t.Fatal(err)
	}
	var after map[string]any
	if err := json.Unmarshal(raw, &after); err != nil {
		t.Fatal(err)
	}
	if after["custom_meta"] != "keep-me" {
		t.Fatalf("lost top-level unknown field: %v", after)
	}
	c := after["members"].(map[string]any)["codex"].(map[string]any)
	if c["model"] != "gpt-5.4" || c["applied_model"] != "relay-id" || c["desired_model"] != "relay-id" || c["last_read_seq"] != float64(2) || c["agy_internal"] != "preserve-this" {
		t.Fatalf("unexpected codex member after sync: %v", c)
	}
	if unread := store.UnreadMention("codex"); unread != 0 {
		t.Fatalf("UnreadMention after sync = %d, want 0", unread)
	}

}

// Only the native agy filestore writes posts in production. This helper seeds
// committed posts for tests that don't run a native CLI.
func seedPost(t *testing.T, store *BoardStore, agent, text string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(store.Dir(), "board.jsonl"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	msg := BoardMessage{Agent: agent, Text: text, Seq: store.Head() + 1}
	_, err = f.WriteString(jsonString(msg) + "\n")
	if closeErr := f.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Refresh(); err != nil {
		t.Fatal(err)
	}
}
