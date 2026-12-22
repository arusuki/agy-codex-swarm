package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Captured from the non-TTY stdout of agy 1.5.18 with an isolated HOME.
func TestReviewModelCatalogTab(t *testing.T) {
	rows := parseAgyModelsOutput("gemini-4-hydrogen-low\tGemini 4 Hydrogen (Low)\n")
	if id, _, err := resolveRelayModel("auto", rows); err != nil || id != "gemini-4-hydrogen-low" {
		t.Fatalf("id=%q rows=%v err=%v", id, rows, err)
	}
}

func TestReviewNoDaemonNoCodexAdd(t *testing.T) {
	t.Setenv(sessionEnvKey, "")
	root := filepath.Join(t.TempDir(), "unavailable")
	if err := os.WriteFile(root, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(daemonRootEnv, root)
	ev := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	ev.ToolCall.Name = "swarm"
	ev.ToolCall.Args = obj{"name": "codex", "action": "add", "brief": "work"}
	var out bytes.Buffer
	err := runAutoHookClient(strings.NewReader(jsonString(ev)), &out)
	if err != nil || !strings.Contains(out.String(), `"decision":"deny"`) {
		t.Error("daemon unavailable but swarm(add,codex) silently passed through")
	}
}

func TestReviewWorkerWorkspace(t *testing.T) {
	parent, child := t.TempDir(), t.TempDir()
	o, dir := setupOrchestrator(t, options{project: parent})
	raw, err := os.ReadFile(filepath.Join(dir, "members.json"))
	if err != nil {
		t.Fatal(err)
	}
	body := strings.Replace(string(raw), testCodexID+"\"", testCodexID+"\",\"workspace_mode\":\"branch\",\"workspace\":"+jsonString(child), 1)
	if err := os.WriteFile(filepath.Join(dir, "members.json"), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if err := o.board.Refresh(); err != nil {
		t.Fatal(err)
	}
	o.HandleHook(t.Context(), HookEvent{Event: "SessionStart", ConversationID: testCodexID, Cwd: child})
	child, err = realDir(child)
	if err != nil {
		t.Fatal(err)
	}
	if p := o.getOrCreateCodexSlot("codex").client.project; p != child {
		t.Errorf("Codex project %q; worker CWD %q", p, child)
	}
}

func TestReviewDuplicateNameNotRelayFailure(t *testing.T) {
	o, _ := setupOrchestrator(t, options{relayModel: "gemini-4-hydrogen-low"})
	o.queryAgyModelsFn = func(context.Context, string) ([]AgyModelInfo, error) {
		return []AgyModelInfo{{ID: "gemini-4-hydrogen-low"}}, nil
	}
	ev := HookEvent{Event: "PostToolUse", ConversationID: testCoordID, Error: "the swarm already has a member named \"codex\""}
	ev.ToolCall.Name = "swarm"
	ev.ToolCall.Args = obj{"action": "add", "name": "codex", "model": "gemini-4-hydrogen-low"}
	post := ev
	ev.Event = "PreToolUse"
	ev.Error = ""
	o.HandleHook(t.Context(), ev)
	o.HandleHook(t.Context(), post)
	ev.ToolCall.Args = obj{"action": "add", "name": "codex-b", "brief": "work"}
	resp, _ := o.HandleHook(t.Context(), ev)
	if resp["decision"] == "deny" {
		t.Error(resp)
	}
}

func TestReviewRejectedSwitch(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	c := o.getOrCreateCodexSlot("codex").client
	before := c.ModelLabel()
	ev := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	ev.ToolCall.Name = "swarm"
	ev.ToolCall.ID = "switch"
	ev.ToolCall.Args = obj{"action": "model", "name": "codex", "model": "gpt-6.2-sol:low"}
	o.HandleHook(t.Context(), ev)
	ev.Event = "PostToolUse"
	ev.Error = "worker \"codex\" is mid-turn; switch its model once status shows it waiting"
	ev.ToolCall.Args["model"] = ""
	o.HandleHook(t.Context(), ev)
	if after := c.ModelLabel(); after != before {
		t.Errorf("switch rejected; client changed %q -> %q", before, after)
	}
}

func TestReviewWorkerStderrStaysLocal(t *testing.T) {
	script := filepath.Join(t.TempDir(), "offline.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nread first\necho LOCAL_DIAGNOSTIC_MARKER >&2\nexit 2\n"), 0700); err != nil {
		t.Fatal(err)
	}
	o, _ := setupOrchestrator(t, options{project: t.TempDir(), codex: script})
	resp, _ := o.HandleHook(t.Context(), HookEvent{Event: "PreInvocation", ConversationID: testCodexID})
	ev := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
	ev.ToolCall.Name = "post_message"
	relay, _ := o.HandleHook(t.Context(), ev)
	if strings.Contains(jsonString(resp), "LOCAL_DIAGNOSTIC_MARKER") {
		t.Error("stderr copied to relay model prompt")
	}
	if strings.Contains(jsonString(relay), "LOCAL_DIAGNOSTIC_MARKER") {
		t.Error("stderr copied to shared board post payload")
	}
}

func TestHookFailureIsolation(t *testing.T) {
	dir := t.TempDir()
	socket, key := filepath.Join(dir, "missing.sock"), filepath.Join(dir, "hook.key")
	ordinary := HookEvent{Event: "PreToolUse", ConversationID: testGemID}
	ordinary.ToolCall.Name = "read_file"
	add := HookEvent{Event: "PreToolUse", ConversationID: testCoordID}
	add.ToolCall.Name = "swarm"
	add.ToolCall.Args = obj{"action": "add", "name": "codex-a"}
	worker := ordinary
	worker.ConversationID = testCodexID
	if err := writePrivateFile(workerMarker(dir, testCodexID), nil); err != nil {
		t.Fatal(err)
	}
	// Both a missing key and a connection failure must fail closed for
	// registered workers while tools in unrelated conversations pass through.
	for _, keyPresent := range []bool{false, true} {
		if keyPresent {
			if err := writePrivateFile(key, []byte("key")); err != nil {
				t.Fatal(err)
			}
		}
		for _, ev := range []HookEvent{ordinary, worker, add} {
			var out bytes.Buffer
			if err := postHookToSocket(socket, key, ev, []byte(jsonString(ev)), &out); err != nil {
				t.Fatal(err)
			}
			if ev.ConversationID == testGemID {
				if out.Len() != 0 {
					t.Fatal(out.String())
				}
			} else if !strings.Contains(out.String(), `"decision":"deny"`) {
				t.Fatalf("missing deny for %v: %s", ev, out.String())
			}
		}
	}
}

func TestConfigRequiresExplicitInheritance(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, configFileRel)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"", "{", `{"codex_bin":"/bin/true"}`, `{"codex_bin":"/bin/true","relay_model":"  "}`} {
		if raw != "" {
			if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := loadInstalledConfig(home); err == nil {
			t.Errorf("accepted missing/malformed relay policy %q", raw)
		}
	}
	t.Setenv("HOME", home)
	if err := runInstall([]string{"--codex", "/usr/bin/true", "--relay-model", "inherit"}); err != nil {
		t.Fatal(err)
	}
	if cfg, err := loadInstalledConfig(home); err != nil || cfg.RelayModel != "" {
		t.Fatalf("explicit inherit rejected: %+v %v", cfg, err)
	}
}

func TestHookFilesPreservedOnErrors(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	path := filepath.Join(home, ".gemini", "config", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"null", "{invalid"} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if err := runInstall([]string{"--codex", "/usr/bin/true", "--relay-model", "inherit"}); err == nil {
			t.Error("invalid user hooks were accepted")
		}
		if err := runUninstall(); err == nil {
			t.Error("uninstall reported false success")
		}
		b, err := os.ReadFile(path)
		if err != nil || string(b) != raw {
			t.Fatal("existing hooks changed")
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := runUninstall(); err == nil {
		t.Fatal("hooks read error ignored")
	}
}

func TestIsolatedWorkspaceRejectsUnsafeFallback(t *testing.T) {
	parent := t.TempDir()
	for _, mode := range []string{"branch", "share"} {
		for _, dir := range []string{"", parent, t.TempDir(), filepath.Join(parent, "missing")} {
			if _, err := workerProject(MemberSnapshot{WorkspaceMode: mode, Workspace: dir}, parent, parent); err == nil {
				t.Errorf("unsafe workspace accepted: %s %s", mode, dir)
			}
		}
	}
}
