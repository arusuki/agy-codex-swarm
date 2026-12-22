package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func replaceRoster(t *testing.T, o *Orchestrator, members map[string]MemberSnapshot) {
	t.Helper()
	if err := atomicWriteFile(filepath.Join(o.board.Dir(), "members.json"), []byte(jsonString(obj{"members": members}))); err != nil {
		t.Fatal(err)
	}
	if err := o.board.Refresh(); err != nil {
		t.Fatal(err)
	}
}

func TestNestedWorkerInheritsCreatorCheckout(t *testing.T) {
	for _, mode := range []string{"branch", "share"} {
		t.Run(mode, func(t *testing.T) {
			main, checkout := t.TempDir(), t.TempDir()
			o, _ := setupOrchestrator(t, options{project: main})
			defer o.Close()
			members := o.board.Members()
			members["gemini"] = MemberSnapshot{ConversationID: testGemID, WorkspaceMode: mode, Workspace: checkout}
			members["helper"] = MemberSnapshot{AddedBy: "gemini", WorkspaceMode: "inherit"}
			members["codex"] = MemberSnapshot{ConversationID: testCodexID, AddedBy: "helper", WorkspaceMode: "inherit"}
			replaceRoster(t, o, members)
			ev := HookEvent{Event: "SessionStart", ConversationID: testCodexID, Cwd: checkout}
			o.HandleHook(t.Context(), ev)
			c := o.getOrCreateCodexSlot("codex").client
			want, _ := realDir(checkout)
			if stopped, _ := c.IsStopped(); stopped || c.project != want {
				t.Fatalf("got project=%q stopped=%v, want %q", c.project, stopped, want)
			}
			ev.Cwd = main
			o.HandleHook(t.Context(), ev)
			if stopped, _ := c.IsStopped(); !stopped {
				t.Fatal("accepted a cwd outside the creator's checkout")
			}
			for _, owner := range []string{"missing", "codex", "helper"} {
				members["helper"] = MemberSnapshot{AddedBy: owner}
				replaceRoster(t, o, members)
				if _, err := o.memberProject(members["codex"], ""); err == nil {
					t.Fatalf("accepted broken added_by chain through %s", owner)
				}
			}
		})
	}
}

func TestGroupKillUsesNativeIdentities(t *testing.T) {
	o, _ := setupOrchestrator(t, options{})
	defer o.Close()
	members := o.board.Members()
	for name, cid := range map[string]string{
		"codex-1": "44444444-4444-4444-8444-444444444444",
		"codex-2": "55555555-5555-4555-8555-555555555555",
		"codex-3": "66666666-6666-4666-8666-666666666666",
	} {
		members[name] = MemberSnapshot{ConversationID: cid}
	}
	replaceRoster(t, o, members)
	for _, name := range []string{"codex", "codex-1", "codex-2", "codex-3"} {
		o.getOrCreateCodexSlot(name)
	}
	for _, name := range []string{"codex-1", "codex-2", "codex-3"} {
		m := members[name]
		m.Phase = "KILLED"
		if name == "codex-3" {
			m.ConversationID = "77777777-7777-4777-8777-777777777777"
		}
		members[name] = m
	}
	replaceRoster(t, o, members)
	ev := HookEvent{Event: "PostToolUse", ConversationID: testCoordID}
	ev.ToolCall.Name = "swarm"
	ev.ToolCall.Args = obj{"action": "kill", "name": "codex"}
	o.HandleHook(t.Context(), ev)
	for name, slot := range o.codexSlots {
		if stopped, _ := slot.client.IsStopped(); stopped != (name == "codex-1" || name == "codex-2") {
			t.Errorf("wrong kill target %s stopped=%v", name, stopped)
		}
	}
}

func TestRestoreOnlyVerifiedBindings(t *testing.T) {
	o, _ := setupOrchestrator(t, options{project: t.TempDir()})
	defer o.Close()
	o.bindingDir = t.TempDir()
	client := o.getOrCreateCodexSlot("codex").client
	client.threadID, client.model, client.effort, client.cursor = "thread-a", "model-a", "high", 1
	if err := client.saveBinding(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(client.bindingPath)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("bad binding permissions: %v %v", info, err)
	}
	original := client.lastBinding
	for _, tc := range []struct {
		name   string
		change func(*workerBinding)
	}{
		{"valid", nil},
		{"other root", func(b *workerBinding) { b.RootCID = testGemID }},
		{"other member", func(b *workerBinding) { b.MemberCID = testGemID }},
		{"other checkout", func(b *workerBinding) { b.Project = t.TempDir() }},
		{"missing thread", func(b *workerBinding) { b.ThreadID = "" }},
		{"invalid cursor", func(b *workerBinding) { b.Cursor = 99 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := original
			if tc.change != nil {
				tc.change(&b)
			}
			if err := atomicWriteFile(client.bindingPath, []byte(jsonString(b))); err != nil {
				t.Fatal(err)
			}
			restarted := NewOrchestrator(o.ctx, o.cancel, o.opts, o.brainDir, nil)
			defer restarted.Close()
			restarted.bindingDir = o.bindingDir
			restarted.BindCoordinator(testCoordID, "")
			if err := restarted.restoreWorkers(); err != nil {
				t.Fatal(err)
			}
			c := restarted.getOrCreateCodexSlot("codex").client
			if tc.change == nil {
				if c.resumeID != "thread-a" || c.ModelLabel() != "model-a (high)" || c.Cursor() != 1 {
					t.Fatal("lost identity, model or cursor")
				}
			} else if stopped, _ := c.IsStopped(); !stopped || restarted.injectNoticeNext == "" {
				t.Fatal("unverified binding was reused without a warning")
			} else {
				ev := HookEvent{Event: "PreToolUse", ConversationID: testCodexID}
				ev.ToolCall.Name = "post_message"
				if resp, _ := restarted.HandleHook(t.Context(), ev); resp["decision"] != "deny" {
					t.Fatal("disconnected worker may still post")
				}
			}
		})
	}
}

func TestSwitchRestoresThreadEffort(t *testing.T) {
	for _, configured := range []string{"low", ""} {
		c := newCodexClient(t.Context(), "codex", parseModelSpec("old:high"), options{}, setupTestBoard(t), nil, nil)
		c.defaultEffort = configured
		c.SetModel(parseModelSpec("new"))
		if c.effort != configured || c.resetEffort != (configured == "") {
			t.Errorf("configured=%q, effort=%q, reset=%v", configured, c.effort, c.resetEffort)
		}
		c.SetModel(parseModelSpec("next:medium"))
		if c.effort != "medium" || c.resetEffort {
			t.Fatal("explicit switch lost its requested effort")
		}
		c.Stop("done")
	}
}

func TestDetachedWorkerCannotUseNativeTools(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv(sessionEnvKey, "")
	t.Setenv(daemonRootEnv, t.TempDir())
	if err := ensurePrivateDir(bindingDir(home)); err != nil {
		t.Fatal(err)
	}
	if err := writePrivateFile(bindingPath(bindingDir(home), testCodexID), []byte("{")); err != nil {
		t.Fatal(err)
	}
	for _, cid := range []string{testCodexID, testGemID} {
		ev := HookEvent{Event: "PreToolUse", ConversationID: cid}
		ev.ToolCall.Name = "post_message"
		var out bytes.Buffer
		if err := runAutoHookClient(strings.NewReader(jsonString(ev)), &out); err != nil {
			t.Fatal(err)
		}
		if (cid == testCodexID && !strings.Contains(out.String(), `"decision":"deny"`)) || (cid == testGemID && out.Len() != 0) {
			t.Fatalf("unexpected worker response for %s: %s", cid, out.String())
		}
	}
}

func TestCancelDuringCodexStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{project: t.TempDir(), codex: makeMockCodexScript(t, "record_start")}, setupTestBoard(t),
		func(event string, _ ...any) {
			if event == "codex_thread" {
				cancel()
			}
		}, nil)
	defer c.Stop("done")
	_, _, summary, _ := c.RunOrResumeTurn(ctx)
	if summary != "Codex interrupted" {
		t.Fatal(summary)
	}
	// Flush the same stdio stream: no sleep or reliance on local turn counters.
	if _, err := c.rpc(t.Context(), "thread/name/set", obj{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(c.project, "turn-started")); !os.IsNotExist(err) {
		t.Fatalf("cancelled startup sent turn/start: %v", err)
	}
}

func TestCancelUnacknowledgedTurnStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c := newCodexClient(t.Context(), "codex", modelSpec{}, options{project: t.TempDir(), codex: makeMockCodexScript(t, "hold_start")}, setupTestBoard(t), nil, nil)
	defer c.Stop("done")
	done := make(chan struct{})
	go func() { defer close(done); c.RunOrResumeTurn(ctx) }()
	for {
		if _, err := os.Stat(filepath.Join(c.project, "turn-started")); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("mock never received turn/start")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not finish")
	}
	select {
	case <-c.done:
	default:
		t.Fatal("untracked process still running")
	}
}
