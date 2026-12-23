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

type modelRequest struct {
	group               bool
	name, action, relay string
	spec                modelSpec
	ready               chan struct{}
}

type codexSlot struct {
	postID            string
	postPending       bool
	postAfter         int64
	undelivered       bool
	resumeAfterRelay  bool
	waitIDs           map[string]int
	waitPending       int
	parkedThisInv     bool
	waitFailedThisInv bool
	deniedThisInv     bool
	parkRetries       int
	parkTextOnly      bool
	workGen           uint64
	mu                sync.Mutex
	name              string
	client            *codexClient
	phase             relayPhase
	outbox            []string
	coveredSeq        int64
	relayedThisInv    bool
	relayRetries      int
	noticeSent        bool
}

func (slot *codexSlot) resetInvFlagsLocked() {
	slot.relayedThisInv = false
	slot.waitPending = 0
	slot.waitIDs = nil
	slot.parkedThisInv = false
	slot.waitFailedThisInv = false
	slot.deniedThisInv = false
}

func (slot *codexSlot) enterParkingLocked() {
	slot.phase = phaseParking
	slot.parkRetries = 0
	slot.parkTextOnly = false
	slot.resetInvFlagsLocked()
}

// A direct tool can be cancelled after its wait released the native hook.
// Pick up subsequent posts before parking, deduplicating a steer or starting
// another turn. A wake spent relaying those posts still owes Codex its mention.
func (slot *codexSlot) collectLatePostsLocked() {
	c := slot.client
	// Stop can reset the slot to idle before the cancelled hook unwinds.
	// Its RunOrResumeTurn still owns the outbox until it releases runMu.
	if slot.phase == phaseWorking || !c.runMu.TryLock() {
		return
	}
	defer c.runMu.Unlock()
	if slot.phase == phaseParking && slot.resumeAfterRelay {
		slot.phase = phaseIdle
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot.phase == phaseIdle {
		slot.resumeAfterRelay = len(c.outbox) > 0
	}
	if len(c.outbox) > 0 {
		slot.outbox = append(slot.outbox, c.outbox...)
		c.outbox = nil
		slot.coveredSeq = max(slot.coveredSeq, c.cursor)
		slot.phase = phaseRelaying
	}
}

func (slot *codexSlot) rosterLabelLocked() string {
	label := slot.client.ModelLabel()
	if slot.undelivered {
		return "[unsent] " + label
	}
	return label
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
	opts         options
	ctx          context.Context
	cancel       context.CancelCauseFunc
	stateDir     string
	bindingDir   string
	disconnected map[string]bool // CIDs that failed validation before the server started
	brainDir     string
	board        *BoardStore
	traceFile    *os.File
	traceMu      sync.Mutex
	monitorInf   os.FileInfo

	mu               sync.Mutex
	rootCID          string
	relayModel       string
	failedRelays     map[string]bool
	relayBlocked     bool
	relayBlockReason string
	queryAgyModelsFn func(context.Context, string) ([]AgyModelInfo, error)
	modelWaitTimeout time.Duration
	frontCalls       int
	activities       map[string]string // member name -> working | waiting | stopped | unknown
	codexSlots       map[string]*codexSlot
	requests         map[string]*modelRequest
	groupModels      map[string]modelSpec
	workerModels     map[string]modelSpec // per-worker dynamically chosen Codex model/effort
	cachedModels     []CodexModelInfo
	modelsLoaded     bool
	injectModelsNext bool
	injectNoticeNext string
	steerMu          sync.Mutex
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
		groupModels:      map[string]modelSpec{},
		requests:         map[string]*modelRequest{},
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
	if err := o.board.Close(); err != nil {
		o.Note("roster_flush_failed", "error", err.Error())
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

func (r *modelRequest) targets(worker string) bool {
	if r.name == worker {
		return true
	}
	prefix, copy := copyGroupPrefix(worker)
	return r.group && copy && prefix == r.name
}

// Only native agy knows which worktree it provisioned for this conversation.
func workerProject(m MemberSnapshot, parent, cwd string) (string, error) {
	isolated := m.WorkspaceMode == "branch" || m.WorkspaceMode == "share"
	if !isolated && m.WorkspaceMode != "" && m.WorkspaceMode != "inherit" {
		return "", fmt.Errorf("unknown native workspace mode")
	}
	if !isolated && m.Workspace == "" {
		if cwd != "" {
			actual, err := realDir(cwd)
			if err != nil || actual != parent {
				return "", fmt.Errorf("worker cwd disagrees with inherited workspace")
			}
		}
		return parent, nil
	}
	if !filepath.IsAbs(m.Workspace) {
		return "", fmt.Errorf("missing worker workspace")
	}
	dir, err := realDir(m.Workspace)
	if err != nil {
		return "", err
	}
	if isolated {
		root, err := realDir(parent)
		if err != nil || root == dir {
			return "", fmt.Errorf("unisolated worker workspace")
		}
	}
	if cwd != "" {
		actual, err := realDir(cwd)
		if err != nil || actual != dir {
			return "", fmt.Errorf("worker cwd disagrees with roster")
		}
	}
	return dir, nil
}

// An inherit worker uses the adding member's checkout, which can itself
// be inherited. Never substitute the coordinator's cwd for a missing owner.
func (o *Orchestrator) memberProject(m MemberSnapshot, cwd string) (string, error) {
	parent := o.opts.project
	if m.AddedBy != "" && m.AddedBy != "coordinator" {
		members := o.board.Members()
		seen := map[string]bool{m.Name: true}
		for owner := m.AddedBy; owner != "" && owner != "coordinator"; {
			creator, ok := members[owner]
			if !ok || seen[owner] || creator.IsKilled() {
				return "", fmt.Errorf("invalid workspace owner")
			}
			seen[owner] = true
			if creator.Workspace != "" || (creator.WorkspaceMode != "inherit" && creator.WorkspaceMode != "") {
				dir, err := workerProject(creator, parent, "")
				if err != nil {
					return "", err
				}
				parent = dir
				break
			}
			owner = creator.AddedBy
		}
	}
	dir, err := workerProject(m, parent, cwd)
	if err == nil && (m.WorkspaceMode == "branch" || m.WorkspaceMode == "share") && dir == o.opts.project {
		return "", fmt.Errorf("isolated workspace points at the coordinator")
	}
	return dir, err
}

func (o *Orchestrator) getOrCreateCodexSlot(name string) *codexSlot {
	o.mu.Lock()
	defer o.mu.Unlock()
	if s, ok := o.codexSlots[name]; ok {
		return s
	}
	m, _ := o.board.Member(name)
	opts := o.opts
	opts.project, _ = o.memberProject(m, "")
	spec, ok := o.workerModels[name]
	if !ok {
		if prefix, copy := copyGroupPrefix(name); copy {
			spec = o.groupModels[prefix]
		}
	}
	// SessionStart may precede the coordinator's PostToolUse for an add.
	for _, r := range o.requests {
		if r.action == "add" && r.targets(name) {
			spec = r.spec
			break
		}
	}
	client := newCodexClient(o.ctx, name, spec, opts, o.board, o.Note, func(member, state string) {
		o.mu.Lock()
		o.activities[member] = state
		o.mu.Unlock()
	})
	s := &codexSlot{name: name, client: client, phase: phaseIdle}
	if o.bindingDir != "" && uuidPattern.MatchString(m.ConversationID) {
		client.bindingPath = bindingPath(o.bindingDir, m.ConversationID)
		client.rootCID = o.rootCID
	}
	if o.stateDir != "" && uuidPattern.MatchString(m.ConversationID) {
		if err := atomicWriteFile(workerMarker(o.stateDir, m.ConversationID), nil); err != nil {
			o.Note("worker_registration_failed", "worker", name)
		}
	}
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

	if o.disconnected[ev.ConversationID] {
		return disconnectedWorkerResponse(ev)
	}

	if IsCodexMember(role) && (ev.Event == "SessionStart" || ev.Event == "PreInvocation") {
		// Always check the current native identity before a process can start.
		err := o.board.Refresh()
		m, found := o.board.Member(role)
		slot := o.getOrCreateCodexSlot(role)
		dir, dirErr := o.memberProject(m, ev.Cwd)
		if err != nil || !found || m.IsKilled() || m.ConversationID != ev.ConversationID || slot.client.memberCID != m.ConversationID || dirErr != nil || dir != slot.client.project {
			slot.client.Stop("worker workspace or identity unavailable")
			slot.mu.Lock()
			slot.workGen++
			if len(slot.outbox) > 0 {
				slot.undelivered = true
			}
			slot.phase = phaseIdle
			slot.parkRetries = 0
			slot.parkTextOnly = false
			slot.resetInvFlagsLocked()
			slot.mu.Unlock()
			o.mu.Lock()
			o.injectNoticeNext = fmt.Sprintf("[agy-codex-swarm] @%s stopped because its native workspace or identity could not be verified.", role)
			o.mu.Unlock()
			if ev.Event == "PreInvocation" {
				return textParkPromptResponse("Codex workspace unavailable."), true
			}
			return nil, false
		}
	}
	switch ev.Event {
	case "SessionStart":
		if IsCodexMember(role) {
			slot := o.getOrCreateCodexSlot(role)
			slot.client.syncRoster(slot.client.ModelLabel(), 0)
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
		// Tool receipts precede PostInvocation. Discard an orphaned
		// request so a cancelled/denied call cannot poison later switches.
		o.mu.Lock()
		for key, r := range o.requests {
			if strings.HasPrefix(key, ev.ConversationID+"/") {
				delete(o.requests, key)
				close(r.ready)
				o.Note("swarm_receipt_missing", "action", r.action, "worker", r.name)
			}
		}
		o.mu.Unlock()
		return nil, false

	case "Stop":
		if IsCodexMember(role) {
			slot := o.getOrCreateCodexSlot(role)
			slot.mu.Lock()
			posted := slot.confirmPost(o.board, false)
			// Invalidate any in-flight RunOrResumeTurn from this turn so a late
			// return after cancellation cannot resurrect phaseParking or clobber a
			// subsequent turn.
			slot.workGen++
			// Stop ends the current native turn. Never strand phaseParking across turns,
			// or the next @mention wake would skip RunOrResumeTurn.
			switch slot.phase {
			case phaseParking, phaseWorking:
				slot.phase = phaseIdle
				slot.parkRetries = 0
				slot.parkTextOnly = false
				slot.resetInvFlagsLocked()
			case phaseRelaying:
				if len(slot.outbox) > 0 {
					slot.undelivered = true
				}
				slot.phase = phaseIdle
				slot.resetInvFlagsLocked()
			default:
				slot.resetInvFlagsLocked()
			}
			label := slot.rosterLabelLocked()
			syncSeq := max(slot.coveredSeq, slot.client.Cursor())
			slot.mu.Unlock()
			slot.client.syncRoster(label, syncSeq)
			if posted {
				o.steerActiveCodexWorkers()
			}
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

	if !requestsCodex(ev) {
		return nil, false
	}
	spec := parseModelSpec(rawModel)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.relayBlocked {
		return obj{"decision": "deny", "reason": o.relayBlockReason}, true
	}
	if action == "model" && spec.model == "" {
		return obj{"decision": "deny", "reason": "Specify a Codex model."}, true
	}
	key := requestKey(ev)
	n, _ := toInt64(ev.ToolCall.Args["n"])
	tasks, _ := ev.ToolCall.Args["tasks"].([]any)
	_, group := o.groupModels[name]
	_, individual := o.board.Member(name)
	// The suffix alone is ambiguous. A separately added codex-1 must not
	// change model when the coordinator switches the individual codex.
	request := &modelRequest{name: name, action: action, spec: spec, relay: o.relayModel, ready: make(chan struct{})}
	request.group = action == "add" && (n > 1 || len(tasks) > 0) || action == "model" && group && !individual
	for id, r := range o.requests {
		if id != key && (r.targets(name) || request.targets(r.name)) {
			return obj{"decision": "deny", "reason": "A model or add request for this worker is still pending."}, true
		}
	}
	if _, ok := o.requests[key]; !ok {
		o.requests[key] = request
	}
	o.Note("codex_"+action+"_intercept", "worker", name, "model", spec.model, "effort", spec.effort, "relay_model", o.relayModel)
	return obj{"decision": "allow", "overwrite": obj{"model": o.relayModel}}, true
}

func requestKey(ev HookEvent) string {
	return ev.ConversationID + "/" + ev.ToolCall.ID + "/" + fmt.Sprint(ev.ToolCall.Args["action"]) + "/" + fmt.Sprint(ev.ToolCall.Args["name"])
}

// Model changes are committed only on the matching native tool receipt.
// A worker can wake from the switch before that receipt reaches the daemon.
func (o *Orchestrator) finishModelRequest(ev HookEvent) {
	key := requestKey(ev)
	o.mu.Lock()
	r := o.requests[key]
	if r == nil {
		o.mu.Unlock()
		return
	}
	delete(o.requests, key)
	var changed []*codexSlot
	if ev.Error == "" {
		if r.group {
			o.groupModels[r.name] = r.spec
		} else {
			o.workerModels[r.name] = r.spec
		}
		if r.action == "model" {
			for name, slot := range o.codexSlots {
				if r.targets(name) {
					o.workerModels[name] = r.spec
					slot.client.SetModel(r.spec)
					changed = append(changed, slot)
				}
			}
		}
	}
	close(r.ready)
	o.mu.Unlock()
	if ev.Error != "" {
		o.handleRelayModelError(r, ev.Error)
		return
	}
	for _, slot := range changed {
		slot.client.syncRoster(slot.client.ModelLabel(), 0)
		o.Note("codex_model_switch", "worker", slot.name, "model", r.spec.model, "effort", r.spec.effort)
	}
}

func (o *Orchestrator) awaitModelRequest(ctx context.Context, role string) bool {
	o.mu.Lock()
	var wait <-chan struct{}
	for _, r := range o.requests {
		if r.targets(role) {
			wait = r.ready
			break
		}
	}
	timeout := o.modelWaitTimeout
	o.mu.Unlock()
	if wait == nil {
		return true
	}
	if timeout <= 0 {
		timeout = 12 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-wait:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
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
			if ev.Error == "" && IsCodexMember(name) {
				o.stopKilledMembers()
			}
		case "add", "model":
			o.finishModelRequest(ev)
		}

	case "post_message":
		o.steerActiveCodexWorkers()
	}
	o.publishMonitor(time.Now())
	return nil, false
}

// Native group kills update the individual roster entries, not a slot with
// the group name. Do not infer membership from a shared name prefix.
func (o *Orchestrator) stopKilledMembers() {
	members := o.board.Members()
	o.mu.Lock()
	var killed []*codexClient
	for name, slot := range o.codexSlots {
		if m, ok := members[name]; ok && m.IsKilled() && m.ConversationID == slot.client.memberCID {
			killed = append(killed, slot.client)
		}
	}
	o.mu.Unlock()
	var wg sync.WaitGroup
	for _, client := range killed {
		wg.Go(func() { client.Stop("removed by swarm kill") })
	}
	wg.Wait()
}

// handleRelayModelError never silently falls back to inheriting an expensive
// primary model. It first tries to pick the next cheapest lightweight model
// from live `agy models`; if none exists, it blocks further Codex spawns and
// instructs the coordinator to inform the user explicitly.
func (o *Orchestrator) handleRelayModelError(req *modelRequest, errMsg string) {
	action, name, prev := req.action, req.name, req.relay
	msg := strings.ToLower(errMsg)
	if prev == "" || !strings.Contains(msg, strings.ToLower(prev)) ||
		!(strings.Contains(msg, "unknown model") || strings.Contains(msg, "unsupported model") || strings.Contains(msg, "model not found") || strings.Contains(msg, "model unavailable")) {
		return
	}
	o.mu.Lock()
	if prev != o.relayModel || o.failedRelays[strings.ToLower(prev)] {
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
	o.steerMu.Lock()
	defer o.steerMu.Unlock()
	head := o.board.Head()
	if head <= o.lastSteerAt {
		return
	}
	targets := o.board.MentionedCodexSince(o.lastSteerAt)
	o.lastSteerAt = head
	o.mu.Lock()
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
	if !o.awaitModelRequest(ctx, role) {
		slot := o.getOrCreateCodexSlot(role)
		slot.mu.Lock()
		if len(slot.outbox) > 0 {
			slot.undelivered = true
		}
		if ctx.Err() != nil {
			// Hook caller disconnected/cancelled; never strand phaseParking into
			// the next turn or clobber a newly started working turn.
			if slot.phase != phaseWorking {
				slot.phase = phaseIdle
				slot.parkRetries = 0
				slot.parkTextOnly = false
				slot.resetInvFlagsLocked()
			}
			slot.mu.Unlock()
			return nil, false
		}
		slot.enterParkingLocked()
		slot.mu.Unlock()
		return parkPromptResponse("Waiting for native swarm tool confirmation."), true
	}
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	slot.collectLatePostsLocked()

	phase := slot.phase

	if phase == phaseParking {
		// Two-step parking (after post_message cleared outbox) or bounded retry
		// inside the same turn: never re-enter RunOrResumeTurn while parking.
		retries := slot.parkRetries
		textOnly := slot.parkTextOnly || retries >= 2
		slot.resetInvFlagsLocked()
		slot.mu.Unlock()
		if textOnly {
			return textParkPromptResponse("Finish parking now."), true
		}
		if retries > 0 {
			return parkRetryPromptResponse(), true
		}
		return parkPromptResponse("Board post confirmed."), true
	}

	if len(slot.outbox) > 0 && (phase == phaseRelaying || slot.undelivered) {
		if slot.undelivered {
			slot.undelivered = false
			slot.relayRetries = 0
			slot.phase = phaseRelaying
		}
		slot.resetInvFlagsLocked()
		slot.mu.Unlock()
		return relayPromptResponse(), true
	}

	_ = o.board.Refresh()
	if phase == phaseIdle && slot.client.ConsumeSteeredWake(o.board.UnreadMention(role)) {
		slot.enterParkingLocked()
		slot.coveredSeq = max(slot.coveredSeq, slot.client.Cursor())
		seq := slot.coveredSeq
		label := slot.rosterLabelLocked()
		slot.mu.Unlock()
		slot.client.syncRoster(label, seq)
		return parkPromptResponse("Already handled mid-turn via steer."), true
	}

	slot.workGen++
	gen := slot.workGen
	slot.phase = phaseWorking
	slot.relayRetries = 0
	slot.parkRetries = 0
	slot.parkTextOnly = false
	slot.resetInvFlagsLocked()
	slot.mu.Unlock()

	o.setMemberActivity(role, "working")
	slot.client.syncRoster(slot.client.ModelLabel(), 0)
	o.publishMonitor(time.Now())

	outbox, coveredSeq, summary, stoppedNotice := slot.client.RunOrResumeTurn(ctx)

	slot.mu.Lock()
	if stoppedNotice != "" && !slot.noticeSent {
		slot.noticeSent = true
		outbox = append(outbox, stoppedNotice)
	}
	slot.coveredSeq = max(slot.coveredSeq, coveredSeq)
	stale := ctx.Err() != nil || slot.phase != phaseWorking || slot.workGen != gen
	if stale {
		if len(outbox) > 0 {
			slot.outbox = append(slot.outbox, outbox...)
			slot.undelivered = true
		}
		if slot.phase == phaseWorking && slot.workGen == gen {
			slot.phase = phaseIdle
			slot.parkRetries = 0
			slot.parkTextOnly = false
			slot.resetInvFlagsLocked()
		}
		syncSeq := slot.coveredSeq
		label := slot.rosterLabelLocked()
		slot.mu.Unlock()
		slot.client.syncRoster(label, syncSeq)
		o.publishMonitor(time.Now())
		return nil, false
	}
	if len(outbox) > 0 {
		slot.outbox = append(slot.outbox, outbox...)
	}
	if len(slot.outbox) > 0 {
		slot.undelivered = false
		slot.phase = phaseRelaying
	} else {
		slot.enterParkingLocked()
	}
	nextPhase := slot.phase
	syncSeq := slot.coveredSeq
	label := slot.rosterLabelLocked()
	slot.mu.Unlock()

	slot.client.syncRoster(label, syncSeq)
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

	if slot.phase == phaseRelaying && ev.ToolCall.Name == "post_message" && len(slot.outbox) > 0 && !slot.postPending {
		if err := o.board.Refresh(); err != nil {
			return obj{"decision": "deny", "reason": "Board unavailable, retry later."}, true
		}
		slot.postPending = true
		slot.postID = ev.ToolCall.ID
		slot.postAfter = o.board.Head()
		return obj{
			"decision":  "allow",
			"overwrite": obj{"text": slot.outbox[0]},
		}, true
	}
	if slot.phase == phaseParking || slot.parkedThisInv {
		if ev.ToolCall.Name == "swarm_wait" {
			slot.waitPending++
			if ev.ToolCall.ID != "" {
				if slot.waitIDs == nil {
					slot.waitIDs = map[string]int{}
				}
				slot.waitIDs[ev.ToolCall.ID]++
			}
			return obj{
				"decision":  "allow",
				"overwrite": obj{"since": slot.coveredSeq, "mentions_only": true},
			}, true
		}
		slot.deniedThisInv = true
		return obj{
			"decision": "deny",
			"reason":   "Codex park step: only call swarm_wait(since=0, mentions_only=true), or reply OK without calling tools.",
		}, true
	}
	return obj{
		"decision": "deny",
		"reason":   "Codex relay step: only call post_message(text=\"relay\") when instructed, otherwise call swarm_wait(since=0, mentions_only=true) or reply OK without calling tools.",
	}, true
}

// A missing or failed receipt is ambiguous if agy committed before the error.
// Check only new posts from this worker, never old identical messages.
func (slot *codexSlot) confirmPost(board *BoardStore, success bool) bool {
	if !slot.postPending || len(slot.outbox) == 0 {
		return false
	}
	if err := board.Refresh(); err == nil {
		for _, m := range board.Messages() {
			if m.Seq > slot.postAfter && m.Agent == slot.name && m.Text == slot.outbox[0] {
				success = true
				slot.client.mu.Lock()
				slot.client.markReadLocked(m.Seq)
				slot.coveredSeq = max(slot.coveredSeq, slot.client.cursor)
				slot.client.mu.Unlock()
				break
			}
		}
	} else if !success {
		return false
	}
	slot.postPending = false
	if !success {
		return false
	}
	slot.outbox = slot.outbox[1:]
	slot.relayedThisInv = true
	slot.relayRetries = 0
	if len(slot.outbox) == 0 {
		slot.phase = phaseParking
		slot.parkRetries = 0
		slot.parkTextOnly = false
	}
	return true
}

func (o *Orchestrator) handleCodexPostToolUse(role string, ev HookEvent) (obj, bool) {
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	posted := false
	switch {
	case ev.ToolCall.Name == "post_message" && slot.phase == phaseRelaying && ev.ToolCall.ID == slot.postID:
		posted = slot.confirmPost(o.board, ev.Error == "")
	case ev.ToolCall.Name == "swarm_wait" && (slot.phase == phaseParking || slot.parkedThisInv) && slot.waitPending > 0:
		matched := ev.ToolCall.ID == "" || len(slot.waitIDs) == 0
		if !matched && slot.waitIDs[ev.ToolCall.ID] > 0 {
			matched = true
			slot.waitIDs[ev.ToolCall.ID]--
			if slot.waitIDs[ev.ToolCall.ID] == 0 {
				delete(slot.waitIDs, ev.ToolCall.ID)
			}
		}
		if matched {
			slot.waitPending--
			if ev.Error == "" {
				slot.parkedThisInv = true
				if !slot.waitFailedThisInv {
					slot.phase = phaseIdle
					slot.parkRetries = 0
					slot.parkTextOnly = false
				}
			} else {
				slot.waitFailedThisInv = true
				slot.phase = phaseParking
			}
		}
	}
	syncSeq := slot.coveredSeq
	label := slot.rosterLabelLocked()
	slot.mu.Unlock()
	slot.client.syncRoster(label, syncSeq)
	if posted {
		o.steerActiveCodexWorkers()
	}
	return nil, false
}

func (o *Orchestrator) handleCodexPostInvocation(role string) (obj, bool) {
	slot := o.getOrCreateCodexSlot(role)
	slot.mu.Lock()
	if slot.confirmPost(o.board, false) {
		defer o.steerActiveCodexWorkers()
	}
	phase := slot.phase
	relayed := slot.relayedThisInv
	parked := slot.parkedThisInv
	waitFailed := slot.waitFailedThisInv
	denied := slot.deniedThisInv
	syncSeq := slot.coveredSeq
	label := slot.rosterLabelLocked()

	if parked && !waitFailed {
		// swarm_wait already completed cleanly in PostToolUse and moved phase to
		// phaseIdle; passthrough so agy's native wait-check/Stop hooks finalize.
		slot.phase = phaseIdle
		slot.parkRetries = 0
		slot.parkTextOnly = false
		slot.resetInvFlagsLocked()
		slot.mu.Unlock()
		slot.client.syncRoster(label, syncSeq)
		return nil, false
	}

	if phase == phaseParking {
		if relayed {
			// Last post_message just landed in this invocation. Do not terminate on
			// post_message (Swarm UI would stay stuck on working / "Posting to the
			// board"); continue to one lightweight parking invocation for swarm_wait.
			slot.parkRetries = 0
			slot.parkTextOnly = false
			slot.resetInvFlagsLocked()
			slot.mu.Unlock()
			slot.client.syncRoster(label, syncSeq)
			return nil, false
		}
		if denied || waitFailed {
			slot.parkRetries++
			if waitFailed {
				slot.parkTextOnly = true
			}
			slot.resetInvFlagsLocked()
			if slot.parkRetries <= 2 {
				slot.mu.Unlock()
				slot.client.syncRoster(label, syncSeq)
				return obj{"terminationBehavior": "force_continue"}, true
			}
			slot.phase = phaseIdle
			slot.parkRetries = 0
			slot.parkTextOnly = false
			slot.mu.Unlock()
			slot.client.syncRoster(label, syncSeq)
			return obj{"terminationBehavior": "terminate"}, true
		}
		// Model either finished parking with a zero-tool text reply (e.g. "OK")
		// or swarm_wait ran without a PostToolUse receipt. Reset to phaseIdle and
		// let agy finalize the turn naturally.
		slot.phase = phaseIdle
		slot.parkRetries = 0
		slot.parkTextOnly = false
		slot.resetInvFlagsLocked()
		slot.mu.Unlock()
		slot.client.syncRoster(label, syncSeq)
		return nil, false
	}

	if phase == phaseRelaying {
		if relayed && len(slot.outbox) > 0 {
			slot.resetInvFlagsLocked()
			slot.mu.Unlock()
			return nil, false
		}
		if !relayed && len(slot.outbox) > 0 {
			slot.relayRetries++
			slot.resetInvFlagsLocked()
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
			// Only agy can assign a sequence AND wake a native waiter. Leave the
			// queue intact for the next invocation instead of forging a board entry.
			count := len(slot.outbox)
			slot.undelivered = true
			slot.phase = phaseIdle
			slot.mu.Unlock()
			o.mu.Lock()
			o.injectNoticeNext += fmt.Sprintf("\n[agy-codex-swarm] @%s has %d unconfirmed board posts. Mention it to retry delivery.", role, count)
			o.mu.Unlock()
			o.Note("codex_relay_unconfirmed", "worker", role, "count", count)
			slot.client.syncRoster("[unsent] "+slot.client.ModelLabel(), syncSeq)
			return obj{"terminationBehavior": "terminate"}, true
		}
	}

	slot.phase = phaseIdle
	slot.parkRetries = 0
	slot.parkTextOnly = false
	slot.resetInvFlagsLocked()
	slot.mu.Unlock()
	slot.client.syncRoster(label, syncSeq)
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
	msg := "[SWARM_BRIDGE_PARK] Call swarm_wait(since=0, mentions_only=true) once now to park. Do not call any other tool or write explanations."
	if summary != "" {
		msg = summary + "\n" + msg
	}
	return obj{
		"injectSteps": []obj{{
			"systemMessage": obj{
				"systemMessage": msg,
			},
		}},
	}
}

func parkRetryPromptResponse() obj {
	return obj{
		"injectSteps": []obj{{
			"systemMessage": obj{
				"systemMessage": "[SWARM_BRIDGE_PARK] REQUIRED: Call swarm_wait(since=0, mentions_only=true) once now, or reply OK without calling any other tool.",
			},
		}},
	}
}

func textParkPromptResponse(summary string) obj {
	msg := "[SWARM_BRIDGE_PARK] Reply with OK only. Do not call any tool."
	if summary != "" {
		msg = summary + "\n" + msg
	}
	return obj{
		"injectSteps": []obj{{
			"systemMessage": obj{
				"systemMessage": msg,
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
		slot.mu.Lock()
		if slot.undelivered {
			entry["unconfirmed_posts"] = len(slot.outbox)
		}
		slot.mu.Unlock()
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
