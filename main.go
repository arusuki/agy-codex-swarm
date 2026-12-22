// agy-codex-swarm launches an interactive native agy /swarm session where any
// worker named "codex" or "codex-*" is seamlessly powered by Codex App Server.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type obj = map[string]any

type options struct {
	project        string
	agy            string
	codex          string
	model          string
	codexModel     string
	relayModel     string
	sandbox        string
	noGemini       bool
	timeout        time.Duration
	stallAfter     time.Duration
	maxFront       int
	maxTools       int
	maxTurns       int
	maxCodexTokens int64
	monitorFile    string
	trace          string
	task           string
	exe            string
}

func parseArgs(args []string) (o options, err error) {
	fs := flag.NewFlagSet("agy-codex-swarm", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: agy-codex-swarm [options] ['initial task']")
		fmt.Fprintln(fs.Output(), "Starts a native interactive agy /swarm session with Codex CLI workers (any worker named codex or codex-*).")
		fs.PrintDefaults()
	}
	fs.StringVar(&o.project, "project", ".", "trusted project directory shared by agy and Codex")
	fs.StringVar(&o.agy, "agy", "agy", "agy CLI executable")
	fs.StringVar(&o.codex, "codex", "codex", "Codex CLI executable")
	fs.StringVar(&o.model, "model", "", "front agy model (default: agy selection)")
	fs.StringVar(&o.codexModel, "codex-model", "", "Codex worker model (default: Codex selection)")
	fs.StringVar(&o.relayModel, "relay-model", "", "optional lightweight agy model for Codex relay turns (e.g. flash_lite)")
	write := fs.Bool("workspace-write", false, "allow Codex workers to edit files in the project sandbox (default: read-only)")
	fs.BoolVar(&o.noGemini, "no-gemini", false, "start with Coordinator + Codex only (do not request a default Gemini worker)")
	fs.DurationVar(&o.timeout, "timeout", 2*time.Hour, "maximum session duration, including idle time")
	fs.DurationVar(&o.stallAfter, "stall-after", 3*time.Minute, "quiet duration with unread mentions before monitor reports stalled")
	fs.IntVar(&o.maxFront, "max-front", 120, "stop session after this many front PostInvocation events (0 disables)")
	fs.IntVar(&o.maxTools, "max-tools", 120, "limit board tool calls per Codex worker")
	fs.IntVar(&o.maxTurns, "max-turns", 12, "limit turn/start calls per Codex worker")
	fs.Int64Var(&o.maxCodexTokens, "max-codex-tokens", 0, "stop Codex worker at reported cumulative thread tokens (0 disables)")
	fs.StringVar(&o.monitorFile, "monitor-file", "", "create a new private JSON status file updated on state change")
	fs.StringVar(&o.trace, "trace", "", "create a new private metadata-only JSONL trace log")

	if err = fs.Parse(args); err != nil {
		return o, err
	}
	o.task = strings.TrimSpace(strings.Join(fs.Args(), " "))
	if len(o.task) > maxPostBytes {
		return o, errors.New("task exceeds 16384 bytes")
	}
	if o.timeout <= 0 || o.stallAfter <= 0 || o.maxFront < 0 || o.maxTools <= 0 || o.maxTurns <= 0 || o.maxCodexTokens < 0 {
		return o, errors.New("invalid timeout or budget flags (see --help)")
	}
	o.sandbox = "read-only"
	if *write {
		o.sandbox = "workspace-write"
	}
	if o.project, err = realDir(o.project); err != nil {
		return o, err
	}
	for _, p := range []*string{&o.agy, &o.codex} {
		if *p, err = exec.LookPath(*p); err != nil {
			return o, err
		}
		if *p, err = filepath.Abs(*p); err != nil {
			return o, err
		}
	}
	o.exe, err = os.Executable()
	return o, err
}

func realDir(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	st, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !st.IsDir() {
		return "", fmt.Errorf("%q is not a directory", resolved)
	}
	return resolved, nil
}

func jsonString(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func buildInitialPrompt(o options, cwdDiffers bool) string {
	codexLabel := o.codexModel
	if codexLabel == "" {
		codexLabel = "default"
	}
	var b strings.Builder
	b.WriteString("/swarm ")
	if o.task != "" {
		b.WriteString("Coordinate this task using the native swarm board.\n")
	} else {
		b.WriteString("Start an interactive native swarm session.\n")
	}
	fmt.Fprintf(&b, "Project: %q.\n", o.project)
	if cwdDiffers {
		fmt.Fprintf(&b, "Note: Your shell working directory is a temporary launcher root; run commands inside %q.\n", o.project)
	}
	fmt.Fprintf(&b, "Any swarm worker named \"codex\" or starting with \"codex-\" is automatically backed by Codex CLI (model: %s, sandbox: %s). All other worker names run as native Gemini workers.\n", codexLabel, o.sandbox)
	if o.task != "" {
		if o.noGemini {
			b.WriteString("Add worker \"codex\" with the user task below as its brief. Let @codex work and report back on the board, then verify and summarize the result for the user in the user's language.\n")
		} else {
			b.WriteString("Add worker \"gemini\" (to review Codex's output and collaborate via @codex/@gemini on the board) and worker \"codex\" with the user task below as its brief. Let them collaborate natively on the board, then verify and present the final result to the user in the user's language.\n")
		}
		fmt.Fprintf(&b, "<user_task>%s</user_task>", jsonString(o.task))
	} else {
		b.WriteString("Wait for the user's instructions before adding workers. You can add native Gemini workers and Codex workers (named codex or codex-*) using the standard swarm tool.")
	}
	return b.String()
}

func stopProcess(cmd *exec.Cmd, done <-chan struct{}, group bool) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	sendSig := func(sig syscall.Signal) {
		if group {
			_ = syscall.Kill(-cmd.Process.Pid, sig)
		} else {
			_ = cmd.Process.Signal(sig)
		}
	}
	select {
	case <-done:
		return
	default:
	}
	sendSig(syscall.SIGTERM)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		sendSig(syscall.SIGKILL)
		<-done
	}
}

func launch(o options) error {
	var traceFile *os.File
	if o.trace != "" {
		f, err := os.OpenFile(o.trace, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		traceFile = f
		defer f.Close()
	}

	realHome, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	realHome, err = realDir(realHome)
	if err != nil {
		return err
	}

	// Keep Unix socket path short on macOS regardless of TMPDIR length.
	rawTmp, err := os.MkdirTemp("/tmp", "agy-cx-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(rawTmp)
	runDir, err := realDir(rawTmp)
	if err != nil {
		return err
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()
	timedCtx, stopTimer := context.WithTimeout(sigCtx, o.timeout)
	defer stopTimer()
	ctx, cancel := context.WithCancelCause(timedCtx)
	defer cancel(nil)

	sessionID := randHex(12)
	hookKey := randHex(32)
	socketPath := filepath.Join(runDir, "front.sock")
	keyFile := filepath.Join(runDir, "hook.key")
	if err := writePrivateFile(keyFile, []byte(hookKey+"\n")); err != nil {
		return err
	}

	brainDir := filepath.Join(realHome, ".gemini", "antigravity-cli", "brain")
	orch := NewOrchestrator(ctx, cancel, o, brainDir, traceFile)
	if err := orch.StartMonitorFile(); err != nil {
		return err
	}
	defer orch.Close()

	srv, err := startHookServer(socketPath, hookKey, orch.HandleHook)
	if err != nil {
		return err
	}
	defer srv.Close()

	fe, err := prepareFrontEnv(ctx, o, runDir, realHome, socketPath, keyFile, sessionID)
	if err != nil {
		return err
	}
	defer fe.Cleanup()

	args := []string{}
	if fe.geminiDir != "" {
		args = append(args, "--gemini_dir", fe.geminiDir)
	}
	args = append(args, "--new-project", "--sandbox")
	if fe.supportsNoSrv {
		args = append(args, "--no-server")
	}
	if o.model != "" {
		args = append(args, "--model", o.model)
	}
	if fe.cwd != o.project {
		args = append(args, "--add-dir", o.project)
	}
	args = append(args, "-i", buildInitialPrompt(o, fe.cwd != o.project))

	cmd := exec.Command(o.agy, args...)
	cmd.Dir = fe.cwd
	cmd.Env = append(os.Environ(), sessionEnvKey+"="+sessionID, "AGY_CLI_DISABLE_AUTO_UPDATE=true")
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return err
	}
	orch.Note("front_started", "gemini_dir_overlay", fe.geminiDir != "", "temporary_workspace", fe.cwd != o.project)

	monCtx, stopMon := context.WithCancel(ctx)
	defer stopMon()
	go orch.RunMonitorLoop(monCtx)

	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		stopProcess(cmd, done, false)
		return context.Cause(ctx)
	case <-done:
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return waitErr
	}
}

func run(args []string) error {
	if len(args) == 4 && args[0] == "_hook" {
		return runHookClient(args[1], args[2], args[3], os.Stdin, os.Stdout)
	}
	o, err := parseArgs(args)
	if err != nil {
		return err
	}
	return launch(o)
}

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "agy-codex-swarm:", err)
		os.Exit(1)
	}
}
