package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"
)

var uuidPattern = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)

type relayPhase int

const (
	phaseIdle relayPhase = iota
	phaseWorking
	phaseRelaying
	phaseParking
)

type codexSlot struct {
	mu             sync.Mutex
	name           string
	client         *codexClient
	phase          relayPhase
	outbox         []string
	coveredSeq     int64
	relayedThisInv bool
	relayRetries   int
	noticeSent     bool
}

type MonitorReport struct {
	State      string            `json:"state"`
	Head       int64             `json:"head"`
	FrontCalls int               `json:"front_calls"`
	Members    map[string]string `json:"members"`
	Unread     map[string]int64  `json:"unread,omitempty"`
	CodexStats map[string]obj    `json:"codex,omitempty"`
	Reason     string            `json:"reason,omitempty"`
	ChangedAt  time.Time         `json:"changed_at"`
}

// Orchestrator is the unified Go state machine coordinating native agy hooks,
// the native swarm board files, Codex worker slots, and local status monitoring.
type Orchestrator struct {
	opts       options
	ctx        context.Context
	cancel     context.CancelCauseFunc
	brainDir   string
	board      *BoardStore
	traceFile  *os.File
	traceMu    sync.Mutex
	monitorInf os.FileInfo

	mu          sync.Mutex
	rootCID     string
	frontCalls  int
	activities  map[string]string // member name -> working | waiting | stopped | unknown
	codexSlots  map[string]*codexSlot
	lastSteerAt int64
	quietSince  time.Time
	lastReport  MonitorReport
	closed      bool
}

func NewOrchestrator(ctx context.Context, cancel context.CancelCauseFunc, opts options, brainDir string, traceFile *os.File) *Orchestrator {
	return &Orchestrator{
		opts:       opts,
		ctx:        ctx,
		cancel:     cancel,
		brainDir:   brainDir,
		board:      NewBoardStore(),
		traceFile:  traceFile,
		activities: map[string]string{},
		codexSlots: map[string]*codexSlot{},
	}
}

func (o *Orchestrator) Note(kind string, attrs ...any) {
	if o.traceFile == nil {
		return
	}
	row := obj{"time": time.Now().UTC(), "event": kind}
	for i := 0; i+1 < len(attrs); i += 2 {
		if k, ok := attrs[i].(string); ok {
			row[k] = attrs[i+1]
		}
	}
	o.traceMu.Lock()
	defer o.traceMu.Unlock()
	_ = json.NewEncoder(o.traceFile).Encode(row)
}

func (o *Orchestrator) StartMonitorFile() error {
	o.mu.Lock()
	o.lastReport = MonitorReport{
		State:     "starting",
		Members:   map[string]string{},
		ChangedAt: time.Now().UTC(),
	}
	snap := o.lastReport
	o.mu.Unlock()

	if o.opts.monitorFile == "" {
		return nil
	}
	if err := writePrivateFile(o.opts.monitorFile, []byte(jsonString(snap)+"\n")); err != nil {
		return err
	}
	st, err := os.Lstat(o.opts.monitorFile)
	if err != nil {
		return err
	}
	o.mu.Lock()
	o.monitorInf = st
	o.mu.Unlock()
	return nil
}

func (o *Orchestrator) RunMonitorLoop(ctx context.Context) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = o.board.Refresh()
			o.publishMonitor(time.Now())
		}
	}
}

func (o *Orchestrator) Close() {
	o.mu.Lock()
	o.closed = true
	slots := make([]*codexSlot, 0, len(o.codexSlots))
	for _, s := range o.codexSlots {
		slots = append(slots, s)
	}
	o.mu.Unlock()

	for _, s := range slots {
		s.client.Stop("session closed")
	}

	o.mu.Lock()
	rep := o.lastReport
	rep.State = "closed"
	rep.Reason = ""
	for k := range rep.Members {
		rep.Members[k] = "stopped"
	}
	rep.ChangedAt = time.Now().UTC()
	o.lastReport = rep
	o.writeMonitorLocked(rep)
	o.mu.Unlock()
	o.Note("closed")
}

func (o *Orchestrator) identifyMember(ev HookEvent) (role string, known bool) {
	if !uuidPattern.MatchString(ev.ConversationID) {
		return "", false
	}

	o.mu.Lock()
	if o.rootCID == "" && ev.Event == "SessionStart" {
		o.rootCID = ev.ConversationID
		swarmDir := filepath.Join(o.brainDir, ev.ConversationID, ".system_generated", "swarm")
		if ev.ArtifactDir != "" {
			swarmDir = filepath.Join(ev.ArtifactDir, ".system_generated", "swarm")
		}
		o.board.Bind(swarmDir)
		o.activities["coordinator"] = "working"
		o.mu.Unlock()
		o.Note("coordinator_bound", "root", ev.ConversationID)
		return "coordinator", true
	}
	root := o.rootCID
	o.mu.Unlock()

	if ev.ConversationID == root {
		return "coordinator", true
	}
	if name, ok := o.board.RoleOf(ev.ConversationID); ok {
		return name, true
	}
	_ = o.board.Refresh()
	if name, ok := o.board.RoleOf(ev.ConversationID); ok {
		return name, true
	}
	return "", false
}

func (o *Orchestrator) getOrCreateCodexSlot(name string) *codexSlot {
	o.mu.Lock()
	defer o.mu.Unlock()
	if s, ok := o.codexSlots[name]; ok {
		return s
	}
	client := newCodexClient(o.ctx, name, o.opts, o.board, o.Note, func(member, state string) {
		o.mu.Lock()
		o.activities[member] = state
		o.mu.Unlock()
	})
	s := &codexSlot{name: name, client: client, phase: phaseIdle}
	o.codexSlots[name] = s
	o.activities[name] = "starting"
	o.Note("codex_registered", "worker", name)
	return s
}

// HandleHook processes every agy hook event and returns (response, hasBody).
// When hasBody is false, _hook emits 0 bytes stdout for clean agy passthrough.
func (o *Orchestrator) HandleHook(ctx context.Context, ev HookEvent) (obj, bool) {
	role, ok := o.identifyMember(ev)
	if !ok {
		return nil, false
	}

	switch ev.Event {
	case "SessionStart":
		if IsCodexMember(role) {
			slot := o.getOrCreateCodexSlot(role)
			_ = o.board.SyncMember(role, slot.client.ModelLabel(), 0)
		} else {
			o.setMemberActivity(role, "working")
		}
		o.publishMonitor(time.Now())
		return nil, false

	case "PreInvocation":
		if IsCodexMember(role) {
			return o.handleCodexPreInvocation(ctx, role)
		}
		o.setMemberActivity(role, "working")
		o.publishMonitor(time.Now())
		return nil, false

	case "PreToolUse":
		if IsCodexMember(role) {
			return o.handleCodexPreToolUse(role, ev)
		}
		return o.handleNativePreToolUse(role, ev)

	case "PostToolUse":
		if IsCodexMember(role) {
			return o.handleCodexPostToolUse(role, ev)
		}
		return o.handleNativePostToolUse(role, ev)

	case "PostInvocation":
		o.recordFrontInvocation(role)
		if IsCodexMember(role) {
			return o.handleCodexPostInvocation(role)
		}
		return nil, false

	case "Stop":
		if IsCodexMember(role) {
			slot := o.getOrCreateCodexSlot(role)
			_ = o.board.SyncMember(role, slot.client.ModelLabel(), slot.client.Cursor())
			if stopped, _ := slot.client.IsStopped(); stopped {
				o.setMemberActivity(role, "stopped")
			} else {
				o.setMemberActivity(role, "waiting")
			}
		} else {
			o.handleNativeStop(role, ev)
		}
		o.Note("lifecycle", "hook", "Stop", "member", role, "termination", ev.TerminationReason, "fully_idle", ev.FullyIdle)
		o.publishMonitor(time.Now())
		return nil, false
	}

	return nil, false
}

func (o *Orchestrator) handleNativePreToolUse(role string, ev HookEvent) (obj, bool) {
	// Only intervene on swarm(action="add", name="codex*") if user configured --relay-model.
	if ev.ToolCall.Name == "swarm" && o.opts.relayModel != "" {
		action, _ := ev.ToolCall.Args["action"].(string)
		name, _ := ev.ToolCall.Args["name"].(string)
		if action == "add" && IsCodexMember(name) {
			return obj{
				"decision":  "allow",
				"overwrite": obj{"model": o.opts.relayModel},
			}, true
		}
	}
	// Empty response => true passthrough (0 bytes stdout). Never auto-approve arbitrary tools.
	return nil, false
}

func (o *Orchestrator) handleNativePostToolUse(role string, ev HookEvent) (obj, bool) {
	_ = o.board.Refresh()
	switch ev.ToolCall.Name {
	case "swarm":
		action, _ := ev.ToolCall.Args["action"].(string)
		name, _ := ev.ToolCall.Args["name"].(string)
		if action == "kill" && IsCodexMember(name) {
			o.mu.Lock()
			slot := o.codexSlots[name]
			o.mu.Unlock()
			if slot != nil {
				slot.client.Stop("removed by swarm kill")
			}
		}
		if action == "add" && IsCodexMember(name) {
			slot := o.getOrCreateCodexSlot(name)
			_ = o.board.SyncMember(name, slot.client.ModelLabel(), 0)
		}

	case "post_message":
		o.steerActiveCodexWorkers()
	}
	o.publishMonitor(time.Now())
	return nil, false
}

// steerActiveCodexWorkers checks newly posted board messages and immediately
// calls turn/steer on any mentioned Codex worker that is currently mid-turn.
func (o *Orchestrator) steerActiveCodexWorkers() {
	o.mu.Lock()
	since := o.lastSteerAt
	o.mu.Unlock()

	head := o.board.Head()
	if head <= since {
		return
	}
	targets := o.board.MentionedCodexSince(since)

	o.mu.Lock()
	if head > o.lastSteerAt {
		o.lastSteerAt = head
	}
	slots := make(map[string]*codexSlot, len(targets))
	for name := range targets {
		if s := o.codexSlots[name]; s != nil {
			slots[name] = s
		}
	}
	o.mu.Unlock()

	for name, msgs := range targets {
		slot := slots[name]
		if slot == nil {
			continue
		}
		for _, m := range msgs {
			slot.client.Steer(m.Seq, m.Agent, m.Text)
		}
	}
}

func (o *Orchestrator) handleCodexPreInvocation(ctx context.Context, role string) (obj, bool) {
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	phase := slot.phase

	// Multi-post drain: still relaying remaining messages from the same Codex turn.
	if phase == phaseRelaying && len(slot.outbox) > 0 {
		slot.relayedThisInv = false
		slot.mu.Unlock()
		return relayPromptResponse(), true
	}

	// If a prior wake arrived for a message already delivered via turn/steer, park cleanly without wasting a Codex turn.
	_ = o.board.Refresh()
	if phase == phaseIdle && slot.client.ConsumeSteeredWake(o.board.UnreadMention(role)) {
		slot.phase = phaseParking
		slot.coveredSeq = max(slot.coveredSeq, slot.client.Cursor())
		slot.mu.Unlock()
		_ = o.board.SyncMember(role, slot.client.ModelLabel(), slot.coveredSeq)
		return parkPromptResponse("Already handled mid-turn via steer."), true
	}

	slot.phase = phaseWorking
	slot.relayedThisInv = false
	slot.relayRetries = 0
	slot.mu.Unlock()

	o.setMemberActivity(role, "working")
	_ = o.board.SyncMember(role, slot.client.ModelLabel(), 0)
	o.publishMonitor(time.Now())

	// Block PreInvocation while codex app-server executes the real turn!
	// Because agy keeps the subagent RUNNING during PreInvocation, Alt+S natively shows ● working.
	outbox, coveredSeq, summary, stoppedNotice := slot.client.RunOrResumeTurn(ctx)

	slot.mu.Lock()
	if stoppedNotice != "" && !slot.noticeSent {
		slot.noticeSent = true
		outbox = append(outbox, stoppedNotice)
	}
	slot.outbox = outbox
	slot.coveredSeq = max(slot.coveredSeq, coveredSeq)
	if len(slot.outbox) > 0 {
		slot.phase = phaseRelaying
	} else {
		slot.phase = phaseParking
	}
	nextPhase := slot.phase
	syncSeq := slot.coveredSeq
	slot.mu.Unlock()

	_ = o.board.SyncMember(role, slot.client.ModelLabel(), syncSeq)
	o.publishMonitor(time.Now())

	if nextPhase == phaseRelaying {
		return relayPromptResponseWithSummary(summary), true
	}
	return parkPromptResponse(summary), true
}

func (o *Orchestrator) handleCodexPreToolUse(role string, ev HookEvent) (obj, bool) {
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	defer slot.mu.Unlock()

	if slot.phase == phaseRelaying && ev.ToolCall.Name == "post_message" && len(slot.outbox) > 0 {
		return obj{
			"decision":  "allow",
			"overwrite": obj{"text": slot.outbox[0]},
		}, true
	}
	if slot.phase == phaseParking && ev.ToolCall.Name == "swarm_wait" {
		return obj{
			"decision":  "allow",
			"overwrite": obj{"since": slot.coveredSeq, "mentions_only": true},
		}, true
	}
	return obj{
		"decision": "deny",
		"reason":   "Codex relay step: only call post_message(text=\"relay\") when instructed, otherwise reply OK without calling tools.",
	}, true
}

func (o *Orchestrator) handleCodexPostToolUse(role string, ev HookEvent) (obj, bool) {
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	if ev.ToolCall.Name == "post_message" && slot.phase == phaseRelaying && len(slot.outbox) > 0 {
		slot.outbox = slot.outbox[1:]
		slot.relayedThisInv = true
		slot.relayRetries = 0
		if len(slot.outbox) == 0 {
			slot.phase = phaseParking
		}
	}
	syncSeq := slot.coveredSeq
	slot.mu.Unlock()

	_ = o.board.Refresh()
	_ = o.board.SyncMember(role, slot.client.ModelLabel(), syncSeq)
	return nil, false
}

func (o *Orchestrator) handleCodexPostInvocation(role string) (obj, bool) {
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	phase := slot.phase
	relayed := slot.relayedThisInv
	syncSeq := slot.coveredSeq

	if phase == phaseParking {
		slot.phase = phaseIdle
		slot.mu.Unlock()
		_ = o.board.SyncMember(role, slot.client.ModelLabel(), syncSeq)
		return obj{"terminationBehavior": "terminate"}, true
	}

	if phase == phaseRelaying {
		if relayed && len(slot.outbox) > 0 {
			// Successfully relayed one post; let the next PreInvocation drain the next queued post.
			slot.relayedThisInv = false
			slot.mu.Unlock()
			return nil, false
		}
		if !relayed && len(slot.outbox) > 0 {
			slot.relayRetries++
			if slot.relayRetries <= 2 {
				slot.mu.Unlock()
				return obj{
					"terminationBehavior": "force_continue",
					"injectSteps": []obj{{
						"systemMessage": obj{
							"systemMessage": "[SWARM_BRIDGE_RELAY] REQUIRED: Call post_message(text=\"relay\") now. Do not output text.",
						},
					}},
				}, true
			}
			// Safety fallback: flush directly to board.jsonl so zero Codex messages are ever lost.
			remaining := append([]string(nil), slot.outbox...)
			slot.outbox = nil
			slot.phase = phaseIdle
			slot.mu.Unlock()
			for _, txt := range remaining {
				_, _ = o.board.AppendFallback(role, txt)
			}
			_ = o.board.SyncMember(role, slot.client.ModelLabel(), max(syncSeq, o.board.Head()))
			o.Note("codex_relay_fallback", "worker", role, "count", len(remaining))
			return obj{"terminationBehavior": "terminate"}, true
		}
	}

	slot.phase = phaseIdle
	slot.mu.Unlock()
	_ = o.board.SyncMember(role, slot.client.ModelLabel(), syncSeq)
	return obj{"terminationBehavior": "terminate"}, true
}

func relayPromptResponse() obj {
	return obj{
		"injectSteps": []obj{{
			"systemMessage": obj{
				"systemMessage": "[SWARM_BRIDGE_RELAY] Call post_message(text=\"relay\") once now. Do not call any other tool or write explanations.",
			},
		}},
	}
}

func relayPromptResponseWithSummary(summary string) obj {
	return obj{
		"injectSteps": []obj{{
			"systemMessage": obj{
				"systemMessage": summary + "\n[SWARM_BRIDGE_RELAY] Call post_message(text=\"relay\") once now. Do not call any other tool or write explanations.",
			},
		}},
	}
}

func parkPromptResponse(summary string) obj {
	return obj{
		"injectSteps": []obj{{
			"systemMessage": obj{
				"systemMessage": summary + "\n[SWARM_BRIDGE_PARK] Reply with OK only. Do not call any tool.",
			},
		}},
	}
}

func (o *Orchestrator) handleNativeStop(role string, ev HookEvent) {
	state := "waiting"
	if ev.TerminationReason != "" && ev.TerminationReason != "NO_TOOL_CALL" && ev.TerminationReason != "TERMINAL_CUSTOM_HOOK" {
		state = "unknown"
	} else if ev.FullyIdle != nil && !*ev.FullyIdle {
		state = "working"
	}
	o.setMemberActivity(role, state)
}

func (o *Orchestrator) setMemberActivity(role, state string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.activities[role] = state
	if state == "working" {
		o.quietSince = time.Time{}
	}
}

func (o *Orchestrator) recordFrontInvocation(role string) {
	o.mu.Lock()
	o.frontCalls++
	count := o.frontCalls
	limit := o.opts.maxFront
	o.mu.Unlock()

	o.Note("front_response", "member", role, "count", count)
	if limit > 0 && count >= limit {
		o.Note("front_limit_reached", "count", count, "limit", limit)
		o.cancel(fmt.Errorf("front invocation limit reached (%d)", count))
	}
}

func (o *Orchestrator) publishMonitor(now time.Time) {
	members := o.board.Members()
	head := o.board.Head()

	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}

	memStates := make(map[string]string, len(members)+len(o.activities))
	unread := map[string]int64{}
	for name, state := range o.activities {
		memStates[name] = state
	}
	for name, m := range members {
		if m.IsKilled() {
			memStates[name] = "stopped"
			continue
		}
		if _, exists := memStates[name]; !exists {
			memStates[name] = "unknown"
		}
		if u := o.board.UnreadMention(name); u > 0 {
			unread[name] = u
		}
	}

	codexStats := map[string]obj{}
	for name, slot := range o.codexSlots {
		turns, tools, tokens, _, _ := slot.client.Stats()
		stopped, stopReason := slot.client.IsStopped()
		entry := obj{"turns": turns, "tools": tools, "tokens": tokens, "stopped": stopped}
		if stopReason != "" {
			entry["stop_reason"] = stopReason
		}
		codexStats[name] = entry
	}

	anyWorking := false
	anyStarting := false
	anyUnknown := false
	for _, st := range memStates {
		switch st {
		case "working":
			anyWorking = true
		case "starting":
			anyStarting = true
		case "unknown":
			anyUnknown = true
		}
	}

	var reason string
	if len(unread) > 0 {
		names := make([]string, 0, len(unread))
		for n := range unread {
			names = append(names, n)
		}
		sort.Strings(names)
		reason = fmt.Sprintf("unread_%s", names[0])
	}

	state := "idle"
	switch {
	case len(memStates) == 0:
		state = "starting"
	case anyWorking:
		state = "active"
		o.quietSince = time.Time{}
	case anyStarting:
		state = "starting"
		o.quietSince = time.Time{}
	case anyUnknown:
		state = "unknown"
		o.quietSince = time.Time{}
	default:
		if len(unread) > 0 {
			if o.quietSince.IsZero() || o.lastReport.Head != head || o.lastReport.Reason != reason {
				o.quietSince = now
			}
			if now.Sub(o.quietSince) >= o.opts.stallAfter {
				state = "stalled"
			} else {
				state = "pending"
			}
		} else {
			o.quietSince = time.Time{}
			state = "idle"
		}
	}

	rep := MonitorReport{
		State:      state,
		Head:       head,
		FrontCalls: o.frontCalls,
		Members:    memStates,
		Unread:     unread,
		CodexStats: codexStats,
		Reason:     reason,
		ChangedAt:  o.lastReport.ChangedAt,
	}

	if monitorEqual(o.lastReport, rep) {
		return
	}
	rep.ChangedAt = now.UTC()
	o.lastReport = rep
	o.Note("monitor", "snapshot", rep)
	o.writeMonitorLocked(rep)
}

func monitorEqual(a, b MonitorReport) bool {
	a.ChangedAt = time.Time{}
	b.ChangedAt = time.Time{}
	return jsonString(a) == jsonString(b)
}

func (o *Orchestrator) writeMonitorLocked(rep MonitorReport) {
	if o.monitorInf == nil || o.opts.monitorFile == "" {
		return
	}
	st, err := os.Lstat(o.opts.monitorFile)
	if err != nil || !st.Mode().IsRegular() || !os.SameFile(o.monitorInf, st) {
		o.monitorInf = nil
		o.Note("monitor_output_failed", "reason", "monitor file replaced or missing")
		return
	}
	if err := atomicWriteFile(o.opts.monitorFile, []byte(jsonString(rep)+"\n")); err != nil {
		o.monitorInf = nil
		o.Note("monitor_output_failed", "reason", err.Error())
		return
	}
	if st, err := os.Lstat(o.opts.monitorFile); err == nil {
		o.monitorInf = st
	}
}

func atomicWriteFile(path string, data []byte) error {
	tmp := path + "." + randHex(8)
	if err := writePrivateFile(tmp, data); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
