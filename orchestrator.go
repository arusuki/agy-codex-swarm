package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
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
// the native swarm board files, dynamic Codex workers/models, and local monitoring.
type Orchestrator struct {
	opts       options
	ctx        context.Context
	cancel     context.CancelCauseFunc
	brainDir   string
	board      *BoardStore
	traceFile  *os.File
	traceMu    sync.Mutex
	monitorInf os.FileInfo

	mu               sync.Mutex
	rootCID          string
	relayModel       string
	failedRelays     map[string]bool
	relayBlocked     bool
	relayBlockReason string
	queryAgyModelsFn func(context.Context, string) ([]AgyModelInfo, error)
	frontCalls       int
	activities       map[string]string // member name -> working | waiting | stopped | unknown
	codexSlots       map[string]*codexSlot
	workerModels     map[string]modelSpec // per-worker dynamically chosen Codex model/effort
	cachedModels     []CodexModelInfo
	modelsLoaded     bool
	injectModelsNext bool
	injectNoticeNext string
	lastSteerAt      int64
	quietSince       time.Time
	lastReport       MonitorReport
	closed           bool
}

func NewOrchestrator(ctx context.Context, cancel context.CancelCauseFunc, opts options, brainDir string, traceFile *os.File) *Orchestrator {
	return &Orchestrator{
		opts:             opts,
		ctx:              ctx,
		cancel:           cancel,
		brainDir:         brainDir,
		board:            NewBoardStore(),
		traceFile:        traceFile,
		relayModel:       opts.relayModel,
		failedRelays:     map[string]bool{},
		queryAgyModelsFn: QueryAgyModels,
		activities:       map[string]string{},
		codexSlots:       map[string]*codexSlot{},
		workerModels:     map[string]modelSpec{},
	}
}

// BindCoordinator pre-binds the orchestrator to a known coordinator conversation
// (used when auto-daemon is lazily spawned mid-session on the first swarm tool call).
func (o *Orchestrator) BindCoordinator(rootCID, artifactDir string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.rootCID != "" {
		return
	}
	o.rootCID = rootCID
	swarmDir := filepath.Join(o.brainDir, rootCID, ".system_generated", "swarm")
	if artifactDir != "" {
		swarmDir = filepath.Join(artifactDir, ".system_generated", "swarm")
	}
	o.board.Bind(swarmDir)
	o.activities["coordinator"] = "working"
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
	if o.rootCID == "" && (ev.Event == "SessionStart" || (ev.Event == "PreToolUse" && ev.ToolCall.Name == "swarm")) {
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
	spec := o.workerModels[name]
	// Also inherit copy-group model spec if coordinator passed `n` or `tasks` under base name (e.g., "codex" -> "codex-1").
	if spec.model == "" && spec.effort == "" {
		if prefix, ok := copyGroupPrefix(name); ok {
			spec = o.workerModels[prefix]
		}
	}
	client := newCodexClient(o.ctx, name, spec, o.opts, o.board, o.Note, func(member, state string) {
		o.mu.Lock()
		o.activities[member] = state
		o.mu.Unlock()
	})
	s := &codexSlot{name: name, client: client, phase: phaseIdle}
	o.codexSlots[name] = s
	o.activities[name] = "starting"
	o.Note("codex_registered", "worker", name, "model", spec.model, "effort", spec.effort)
	return s
}

func (o *Orchestrator) getCodexModels(ctx context.Context) []CodexModelInfo {
	o.mu.Lock()
	if o.modelsLoaded {
		out := append([]CodexModelInfo(nil), o.cachedModels...)
		o.mu.Unlock()
		return out
	}
	bin := o.opts.codex
	o.mu.Unlock()

	models, err := QueryCodexModels(ctx, bin)
	if err != nil {
		o.Note("codex_models_error", "error", err.Error())
		return nil
	}
	o.mu.Lock()
	o.cachedModels = models
	o.modelsLoaded = true
	o.mu.Unlock()
	return models
}

func formatCodexModelsNote(models []CodexModelInfo) string {
	if len(models) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("[Codex Swarm Models] Any worker named \"codex\" or \"codex-*\" runs on Codex CLI. Omit model to use Codex's default, or pass any model ID below (optionally with :effort, e.g. gpt-6.3-astra:high) to swarm(action=\"add\"|\"model\"):\n")
	for _, m := range models {
		fmt.Fprintf(&b, "- %s", m.ID)
		if m.DisplayName != "" && !strings.EqualFold(m.DisplayName, m.ID) {
			fmt.Fprintf(&b, " (%s)", m.DisplayName)
		}
		if m.IsDefault {
			b.WriteString(" [default]")
		}
		if len(m.Efforts) > 0 {
			fmt.Fprintf(&b, " [efforts: %s]", strings.Join(m.Efforts, ", "))
		}
		b.WriteByte('\n')
	}
	return strings.TrimRight(b.String(), "\n")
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
		if role == "coordinator" {
			o.mu.Lock()
			wantModels := o.injectModelsNext
			o.injectModelsNext = false
			notice := o.injectNoticeNext
			o.injectNoticeNext = ""
			o.mu.Unlock()
			var parts []string
			if notice != "" {
				parts = append(parts, notice)
			}
			if wantModels {
				if note := formatCodexModelsNote(o.getCodexModels(ctx)); note != "" {
					parts = append(parts, note)
				}
			}
			if len(parts) > 0 {
				return obj{
					"injectSteps": []obj{{"systemMessage": obj{"systemMessage": strings.Join(parts, "\n\n")}}},
				}, true
			}
		}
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
	if ev.ToolCall.Name != "swarm" {
		// Empty response => true passthrough (0 bytes stdout). Never auto-approve arbitrary tools.
		return nil, false
	}
	action, _ := ev.ToolCall.Args["action"].(string)
	name, _ := ev.ToolCall.Args["name"].(string)
	rawModel, _ := ev.ToolCall.Args["model"].(string)

	switch action {
	case "add":
		if !IsCodexMember(name) {
			return nil, false
		}
		spec := parseModelSpec(rawModel)
		o.mu.Lock()
		if o.relayBlocked {
			reason := o.relayBlockReason
			o.mu.Unlock()
			return obj{
				"decision": "deny",
				"reason":   reason,
			}, true
		}
		o.workerModels[name] = spec
		relay := o.relayModel
		o.mu.Unlock()
		o.Note("codex_add_intercept", "worker", name, "model", spec.model, "effort", spec.effort, "relay_model", relay)

		// Rewrite agy's model arg so agy never rejects Codex model names (like "gpt-6.3-astra").
		if relay != "" || rawModel != "" {
			return obj{
				"decision":  "allow",
				"overwrite": obj{"model": relay},
			}, true
		}
		return nil, false

	case "model":
		if !IsCodexMember(name) {
			return nil, false
		}
		spec := parseModelSpec(rawModel)
		o.mu.Lock()
		if o.relayBlocked {
			reason := o.relayBlockReason
			o.mu.Unlock()
			return obj{
				"decision": "deny",
				"reason":   reason,
			}, true
		}
		o.workerModels[name] = spec
		relay := o.relayModel
		var matched []*codexSlot
		for sName, slot := range o.codexSlots {
			if sName == name {
				matched = append(matched, slot)
			} else if pfx, ok := copyGroupPrefix(sName); ok && pfx == name {
				o.workerModels[sName] = spec
				matched = append(matched, slot)
			}
		}
		o.mu.Unlock()

		for _, slot := range matched {
			slot.client.SetModel(spec)
			_ = o.board.SyncMember(slot.name, slot.client.ModelLabel(), 0)
		}
		o.Note("codex_model_switch", "worker", name, "model", spec.model, "effort", spec.effort)
		if relay != "" || rawModel != "" {
			return obj{
				"decision":  "allow",
				"overwrite": obj{"model": relay},
			}, true
		}
		return nil, false
	}

	return nil, false
}

func (o *Orchestrator) handleNativePostToolUse(role string, ev HookEvent) (obj, bool) {
	_ = o.board.Refresh()
	switch ev.ToolCall.Name {
	case "swarm":
		action, _ := ev.ToolCall.Args["action"].(string)
		name, _ := ev.ToolCall.Args["name"].(string)
		switch action {
		case "models":
			if role == "coordinator" {
				o.mu.Lock()
				o.injectModelsNext = true
				o.mu.Unlock()
				go func() { _ = o.getCodexModels(o.ctx) }()
			}
		case "kill":
			if IsCodexMember(name) {
				o.mu.Lock()
				slot := o.codexSlots[name]
				o.mu.Unlock()
				if slot != nil {
					slot.client.Stop("removed by swarm kill")
				}
			}
		case "add":
			if IsCodexMember(name) {
				if ev.Error != "" {
					o.handleRelayModelError(action, name, ev.Error)
					break
				}
				// Handle both single worker ("codex") and sharded copies ("codex-1".."codex-k").
				for mName, m := range o.board.Members() {
					if !IsCodexMember(mName) || m.IsKilled() {
						continue
					}
					if mName == name || strings.HasPrefix(mName, name+"-") {
						slot := o.getOrCreateCodexSlot(mName)
						_ = o.board.SyncMember(mName, slot.client.ModelLabel(), 0)
					}
				}
			}
		case "model":
			if IsCodexMember(name) {
				if ev.Error != "" {
					o.handleRelayModelError(action, name, ev.Error)
					break
				}
				o.mu.Lock()
				slots := make([]*codexSlot, 0, len(o.codexSlots))
				for sName, slot := range o.codexSlots {
					if sName == name || strings.HasPrefix(sName, name+"-") {
						slots = append(slots, slot)
					}
				}
				o.mu.Unlock()
				for _, slot := range slots {
					_ = o.board.SyncMember(slot.name, slot.client.ModelLabel(), 0)
				}
			}
		}

	case "post_message":
		o.steerActiveCodexWorkers()
	}
	o.publishMonitor(time.Now())
	return nil, false
}

// handleRelayModelError never silently falls back to inheriting an expensive
// primary model. It first tries to pick the next cheapest lightweight model
// from live `agy models`; if none exists, it blocks further Codex spawns and
// instructs the coordinator to inform the user explicitly.
func (o *Orchestrator) handleRelayModelError(action, name, errMsg string) {
	o.mu.Lock()
	prev := o.relayModel
	if prev == "" {
		o.mu.Unlock()
		return
	}
	o.failedRelays[strings.ToLower(prev)] = true
	exclude := make([]string, 0, len(o.failedRelays))
	for k := range o.failedRelays {
		exclude = append(exclude, k)
	}
	queryFn := o.queryAgyModelsFn
	agyBin := o.opts.agy
	o.mu.Unlock()

	if queryFn != nil {
		if models, err := queryFn(o.ctx, agyBin); err == nil {
			if next, ok := pickCheapestRelayModel(models, exclude...); ok {
				o.mu.Lock()
				o.relayModel = next.ID
				o.injectNoticeNext = fmt.Sprintf("[agy-codex-swarm] Relay model %q failed (%s). Automatically switched to next cheapest lightweight model %q — please retry swarm(action=%q, name=%q).",
					prev, errMsg, next.ID, action, name)
				o.mu.Unlock()
				o.Note("relay_model_switched", "from", prev, "to", next.ID, "error", errMsg)
				return
			}
		}
	}

	reason := fmt.Sprintf("Relay model %q failed (%s) and no other cheap agy model is available; refusing to silently fall back to your primary model. Tell the user to run `agy-codex-swarm install` or explicitly opt in with `--relay-model inherit`.", prev, errMsg)
	o.mu.Lock()
	o.relayBlocked = true
	o.relayBlockReason = reason
	o.injectNoticeNext = "[agy-codex-swarm] " + reason
	o.mu.Unlock()
	o.Note("relay_model_blocked", "previous", prev, "error", errMsg)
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

	if phase == phaseRelaying && len(slot.outbox) > 0 {
		slot.relayedThisInv = false
		slot.mu.Unlock()
		return relayPromptResponse(), true
	}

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
		entry := obj{"turns": turns, "tools": tools, "tokens": tokens, "model": slot.client.ModelLabel(), "stopped": stopped}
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
			if o.opts.stallAfter > 0 && now.Sub(o.quietSince) >= o.opts.stallAfter {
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
