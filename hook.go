package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const sessionEnvKey = "AGY_SWARM_SESSION"

// HookEvent mirrors agy's strict camelCase command-hook stdin JSON payload.
type HookEvent struct {
	Event             string `json:"hookEventName"`
	ConversationID    string `json:"conversationId"`
	ArtifactDir       string `json:"artifactDirectoryPath"`
	TranscriptPath    string `json:"transcriptPath"`
	ModelName         string `json:"modelName"`
	Cwd               string `json:"cwd"`
	InvocationNum     int    `json:"invocationNum"`
	FullyIdle         *bool  `json:"fullyIdle"`
	TerminationReason string `json:"terminationReason"`
	Error             string `json:"error"`
	ToolCall          struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		Args obj    `json:"args"`
	} `json:"toolCall"`
}

// hookServer exposes a session-private Unix socket authenticated via a 0600 key file.
type hookServer struct {
	socket  string
	key     string
	srv     *http.Server
	handler func(context.Context, HookEvent) (obj, bool)
}

func startHookServer(socket, key string, handler func(context.Context, HookEvent) (obj, bool)) (*hookServer, error) {
	l, err := net.Listen("unix", socket)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socket, 0600); err != nil {
		_ = l.Close()
		return nil, err
	}
	hs := &hookServer{socket: socket, key: key, handler: handler}
	hs.srv = &http.Server{
		Handler:           hs,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		// No WriteTimeout: PreInvocation intentionally blocks while a Codex turn runs.
	}
	go func() {
		_ = hs.srv.Serve(l)
	}()
	return hs, nil
}

func (hs *hookServer) Close() {
	if hs == nil || hs.srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if hs.srv.Shutdown(ctx) != nil {
		_ = hs.srv.Close()
	}
}

func (hs *hookServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+hs.key)) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var ev HookEvent
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&ev); err != nil {
		http.Error(w, "bad hook payload", http.StatusBadRequest)
		return
	}
	resp, hasBody := hs.handler(r.Context(), ev)
	if !hasBody || len(resp) == 0 {
		// 204 signals true passthrough (0 bytes stdout for agy PreToolUse).
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func requestsCodex(ev HookEvent) bool {
	if ev.Event != "PreToolUse" || ev.ToolCall.Name != "swarm" {
		return false
	}
	name, _ := ev.ToolCall.Args["name"].(string)
	action, _ := ev.ToolCall.Args["action"].(string)
	return IsCodexMember(name) && (action == "add" || action == "model")
}

func bridgeUnavailable(ev HookEvent, out io.Writer) error {
	if !requestsCodex(ev) {
		return nil
	}
	return json.NewEncoder(out).Encode(obj{"decision": "deny", "reason": "Codex bridge unavailable. Check agy-codex-swarm status and reinstall the hooks before retrying."})
}

// The per-session marker survives a crashed daemon. A lost connection must
// never give a previously registered relay worker unrestricted native tools.
func workerMarker(dir, cid string) string { return filepath.Join(dir, "worker-"+cid) }

func disconnectedWorkerResponse(ev HookEvent) (obj, bool) {
	switch ev.Event {
	case "PreToolUse":
		return obj{"decision": "deny", "reason": "Codex worker disconnected. No native tools may run as this worker."}, true
	case "PreInvocation":
		return textParkPromptResponse("Codex worker disconnected."), true
	case "PostInvocation":
		return obj{"terminationBehavior": "terminate"}, true
	default:
		return nil, false
	}
}

func unavailableWorker(ev HookEvent, out io.Writer) error {
	response, ok := disconnectedWorkerResponse(ev)
	if !ok {
		return nil
	}
	return json.NewEncoder(out).Encode(response)
}

func postHookToSocket(socket, keyFile string, ev HookEvent, rawIn []byte, out io.Writer) error {
	registered := func() bool {
		if !uuidPattern.MatchString(ev.ConversationID) {
			return false
		}
		_, err := os.Stat(workerMarker(filepath.Dir(keyFile), ev.ConversationID))
		return err == nil
	}
	unavailable := func() error {
		if registered() {
			return unavailableWorker(ev, out)
		}
		return bridgeUnavailable(ev, out)
	}
	keyBytes, err := os.ReadFile(keyFile)
	key := strings.TrimSpace(string(keyBytes))
	if err != nil || key == "" {
		return unavailable()
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if ev.Event == "PreInvocation" {
		// No artificial cap on Codex turn duration; exits cleanly if agy cancels the hook.
		ctx, cancel = context.WithCancel(context.Background())
	} else {
		ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
	}
	defer cancel()

	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
		DisableKeepAlives: true,
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/hook", bytes.NewReader(rawIn))
	if err != nil {
		return unavailable()
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")

	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return unavailable()
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		if ev.Event == "PreToolUse" || ev.Event == "PreInvocation" {
			return unavailable()
		}
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		if requestsCodex(ev) || registered() {
			return unavailable()
		}
		return errors.New("hook server rejected request")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || !json.Valid(body) {
		return unavailable()
	}
	_, err = out.Write(body)
	return err
}

// runHookClient implements `_hook <socket> <keyfile> <sessionID>` (direct launcher mode).
func runHookClient(socket, keyFile, sessionID string, in io.Reader, out io.Writer) error {
	if os.Getenv(sessionEnvKey) != sessionID {
		return nil
	}
	rawIn, err := io.ReadAll(io.LimitReader(in, 4<<20))
	if err != nil {
		return nil
	}
	var ev HookEvent
	if err := json.Unmarshal(rawIn, &ev); err != nil {
		return nil
	}
	return postHookToSocket(socket, keyFile, ev, rawIn, out)
}

// runAutoHookClient implements `_hook` (zero-arg global install mode for normal `agy` + `/swarm`).
// Non-swarm conversations exit in microseconds with 0 bytes stdout.
func runAutoHookClient(in io.Reader, out io.Writer) error {
	// If this agy was launched by the direct CLI wrapper, let the wrapper's hook handle it.
	if os.Getenv(sessionEnvKey) != "" {
		return nil
	}
	rawIn, err := io.ReadAll(io.LimitReader(in, 4<<20))
	if err != nil {
		return nil
	}
	var ev HookEvent
	if err := json.Unmarshal(rawIn, &ev); err != nil || !uuidPattern.MatchString(ev.ConversationID) {
		return bridgeUnavailable(ev, out)
	}

	root := daemonRootDir()

	// On a quick --conversation restart the previous daemon can still be
	// waiting for its next parent-PID poll. Let it release its directory first.
	if meta, ok := lookupDaemonByCID(root, ev.ConversationID); ok {
		if meta.AgyPID <= 1 || pidAlive(meta.AgyPID) {
			return postHookToSocket(meta.Socket, meta.KeyFile, ev, rawIn, out)
		}
		deadline := time.Now().Add(5 * time.Second)
		for pidAlive(meta.DaemonPID) {
			if time.Now().After(deadline) {
				if _, err := os.Stat(workerMarker(filepath.Dir(meta.KeyFile), ev.ConversationID)); err == nil {
					return unavailableWorker(ev, out)
				}
				return bridgeUnavailable(ev, out)
			}
			time.Sleep(50 * time.Millisecond)
		}
	} else if meta.KeyFile != "" {
		return unavailableWorker(ev, out)
	}

	// New members may run their first hook before the coordinator receives
	// PostToolUse. Resolve them against the live native roster first.
	if ev.Event == "SessionStart" || ev.Event == "PreInvocation" || ev.Event == "PreToolUse" || ev.Event == "PostToolUse" {
		if meta, ok := discoverDaemonForMember(root, ev.ConversationID); ok {
			return postHookToSocket(meta.Socket, meta.KeyFile, ev, rawIn, out)
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return bridgeUnavailable(ev, out)
	}
	if _, err := os.Stat(bindingPath(bindingDir(home), ev.ConversationID)); err == nil {
		return unavailableWorker(ev, out)
	}

	// Bind at the coordinator's first add, including a native worker that
	// may itself add Codex helpers. A resumed coordinator can wake existing
	// workers by a post alone, before any new swarm(add) or swarm(models).
	action, _ := ev.ToolCall.Args["action"].(string)
	start := ev.Event == "PreToolUse" && ev.ToolCall.Name == "swarm" && (action == "models" || action == "add")
	if !start && (ev.Event == "SessionStart" || ev.Event == "PreInvocation" ||
		ev.Event == "PreToolUse" && (ev.ToolCall.Name == "post_message" || ev.ToolCall.Name == "swarm")) {
		artifact := ev.ArtifactDir
		if artifact == "" {
			artifact = filepath.Join(home, ".gemini", "antigravity-cli", "brain", ev.ConversationID)
		}
		_, members, err := readMembersFile(filepath.Join(artifact, ".system_generated", "swarm", "members.json"))
		start = err == nil && members["coordinator"].ConversationID == ev.ConversationID
	}
	if start {
		if meta, err := ensureDaemonForSwarm(root, ev); err == nil {
			return postHookToSocket(meta.Socket, meta.KeyFile, ev, rawIn, out)
		}
	}
	return bridgeUnavailable(ev, out)
}
