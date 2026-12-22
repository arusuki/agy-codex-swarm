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

// runHookClient implements the `_hook <socket> <keyfile> <sessionID>` subcommand
// invoked by agy's command hooks.
func runHookClient(socket, keyFile, sessionID string, in io.Reader, out io.Writer) error {
	// Silently pass through if another unrelated agy session discovers a fallback workspace hook.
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
	keyBytes, err := os.ReadFile(keyFile)
	if err != nil {
		return nil
	}
	key := strings.TrimSpace(string(keyBytes))
	if key == "" {
		return nil
	}

	// PreInvocation blocks while Codex runs a full turn; other hooks are short control calls.
	timeout := 15 * time.Second
	if ev.Event == "PreInvocation" {
		timeout = 4 * time.Hour
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
		DisableKeepAlives: true,
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/hook", bytes.NewReader(rawIn))
	if err != nil {
		return nil
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")

	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		// Fail open (0 bytes stdout) so normal front tools are never bricked by shutdown/glitches.
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		return errors.New("hook server rejected request")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	_, err = out.Write(body)
	return err
}
