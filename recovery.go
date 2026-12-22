package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Keep the minimum information needed to reattach to a Codex thread outside
// the ephemeral daemon directory. Board posts and prompts are never copied.
type workerBinding struct {
	RootCID       string `json:"root_cid"`
	MemberCID     string `json:"member_cid"`
	Name          string `json:"name"`
	Project       string `json:"project"`
	ThreadID      string `json:"thread_id"`
	Model         string `json:"model"`
	Effort        string `json:"effort,omitempty"`
	DefaultEffort string `json:"default_effort,omitempty"`
	ResetEffort   bool   `json:"reset_effort,omitempty"`
	Cursor        int64  `json:"cursor"`
}

func bindingDir(home string) string {
	return filepath.Join(home, ".gemini", "agy-codex-swarm")
}

func bindingPath(dir, cid string) string {
	return filepath.Join(dir, cid+".json")
}

func (c *codexClient) saveBinding() error {
	if c.bindingPath == "" {
		return nil
	}
	c.bindingMu.Lock()
	defer c.bindingMu.Unlock()
	c.mu.Lock()
	b := workerBinding{
		RootCID: c.rootCID, MemberCID: c.memberCID, Name: c.name, Project: c.project,
		ThreadID: c.threadID, Model: c.model, Effort: c.effort, DefaultEffort: c.defaultEffort,
		ResetEffort: c.resetEffort, Cursor: c.cursor,
	}
	if b.Model == "" {
		b.Model = c.resolvedModel
	}
	if b.ThreadID == "" {
		b.ThreadID = c.resumeID
	}
	c.mu.Unlock()
	if b.ThreadID == "" || b == c.lastBinding {
		return nil
	}
	if err := atomicWriteFile(c.bindingPath, []byte(jsonString(b)+"\n")); err != nil {
		return err
	}
	c.lastBinding = b
	return nil
}

// Called only during daemon startup, before accepting any hook requests.
func (c *codexClient) restoreBinding() error {
	raw, err := os.ReadFile(c.bindingPath)
	if err != nil {
		return err
	}
	var b workerBinding
	if json.Unmarshal(raw, &b) != nil || b.RootCID != c.rootCID || b.MemberCID != c.memberCID ||
		b.Name != c.name || b.Project == "" || b.Project != c.project || b.ThreadID == "" ||
		b.Model == "" || b.Cursor < 0 || b.Cursor > c.board.Head() {
		return errors.New("invalid Codex worker binding")
	}
	c.resumeID, c.model, c.effort = b.ThreadID, b.Model, b.Effort
	c.defaultEffort, c.resetEffort, c.cursor = b.DefaultEffort, b.ResetEffort, b.Cursor
	c.lastBinding = b
	return nil
}

func (o *Orchestrator) restoreWorkers() error {
	if err := o.board.Refresh(); err != nil {
		return err
	}
	// Existing mentions are handled by the restored worker's next board
	// read. Only new posts can have arrived during a live turn.
	o.lastSteerAt = o.board.Head()
	members := o.board.Members()
	if len(members) > 0 && members["coordinator"].ConversationID != o.rootCID {
		return errors.New("swarm coordinator identity mismatch")
	}
	o.disconnected = make(map[string]bool)
	for name, m := range members {
		if !IsCodexMember(name) || m.IsKilled() {
			continue
		}
		slot := o.getOrCreateCodexSlot(name)
		if err := slot.client.restoreBinding(); err != nil {
			// An old roster label cannot authenticate a thread or its workspace.
			o.disconnected[m.ConversationID] = true
			slot.client.Stop("Codex thread binding unavailable")
			o.injectNoticeNext += fmt.Sprintf("\n[agy-codex-swarm] @%s could not be reattached safely. Add a new Codex worker with a different name.", name)
			continue
		}
		slot.coveredSeq = slot.client.Cursor()
		// Shutdown may have raced a busy roster. Only replay state from a
		// binding verified against this coordinator, member and checkout.
		if label := slot.client.ModelLabel(); slot.coveredSeq > m.LastReadSeq || label != m.Model {
			slot.client.syncRoster(label, slot.coveredSeq)
		}
		o.activities[name] = "waiting"
	}
	return nil
}
