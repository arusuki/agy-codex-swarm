package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	daemonRootEnv = "AGY_SWARM_DAEMON_ROOT"
	configFileRel = ".gemini/config/agy-codex-swarm.json"
)

// installedConfig is stored at ~/.gemini/config/agy-codex-swarm.json.
// Empty fields follow Codex CLI's own ~/.codex/config.toml defaults.
type installedConfig struct {
	AgyBin     string `json:"agy_bin,omitempty"`
	CodexBin   string `json:"codex_bin,omitempty"`
	CodexModel string `json:"codex_model,omitempty"`
	RelayModel string `json:"relay_model,omitempty"`
	Sandbox    string `json:"sandbox,omitempty"`
}

type daemonMeta struct {
	RootCID   string `json:"root_cid"`
	ShortID   string `json:"short_id"`
	AgyPID    int    `json:"agy_pid"`
	DaemonPID int    `json:"daemon_pid"`
	Socket    string `json:"socket"`
	KeyFile   string `json:"key_file"`
	Project   string `json:"project"`
	SwarmDir  string `json:"swarm_dir"`
}

func daemonRootDir() string {
	if env := strings.TrimSpace(os.Getenv(daemonRootEnv)); env != "" {
		return env
	}
	return fmt.Sprintf("/tmp/agy-cx-%d", os.Getuid())
}

func ensurePrivateDir(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("unsafe daemon path: %s", path)
	}
	return os.Chmod(path, 0700)
}

func loadInstalledConfig(home string) (installedConfig, error) {
	var cfg installedConfig
	raw, err := os.ReadFile(filepath.Join(home, configFileRel))
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, err
	}
	if !filepath.IsAbs(cfg.CodexBin) || strings.TrimSpace(cfg.RelayModel) == "" {
		return cfg, errors.New("missing Codex executable or explicit relay policy; rerun agy-codex-swarm install")
	}
	if cfg.RelayModel == "inherit" {
		cfg.RelayModel = ""
	} else if !filepath.IsAbs(cfg.AgyBin) {
		return cfg, errors.New("missing agy executable; rerun agy-codex-swarm install")
	}
	return cfg, nil
}

// Never replace an unreadable or malformed user hooks file with an empty document.
func readHooks(path string) (obj, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
			return obj{}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return obj{}, nil
	}
	var doc obj
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("invalid %s: %w", path, err)
	}
	if doc == nil {
		return nil, fmt.Errorf("%s must contain a JSON object", path)
	}
	return doc, nil
}

func buildGlobalHookSpec(exe string) obj {
	cmdStr := "exec " + shellQuote(exe) + " _hook"
	shortHook := obj{"type": "command", "command": cmdStr, "timeout": 15}
	longHook := obj{"type": "command", "command": cmdStr, "timeout": 86400}
	return obj{
		"SessionStart":   []obj{shortHook},
		"PreInvocation":  []obj{longHook},
		"PostInvocation": []obj{shortHook},
		"PreToolUse":     []obj{{"matcher": ".*", "hooks": []obj{shortHook}}},
		"PostToolUse":    []obj{{"matcher": "^(post_message|read_board|swarm|swarm_wait)$", "hooks": []obj{shortHook}}},
		"Stop":           []obj{shortHook},
	}
}

// runInstall registers global hooks, skill, and default config into ~/.gemini/config
// so normal `agy` + `/swarm ...` works automatically without a wrapper launcher.
func runInstall(args []string) error {
	fs := flag.NewFlagSet("agy-codex-swarm install", flag.ContinueOnError)
	var agyBin, codexBin, codexModel, relayModel, sandbox string
	fs.StringVar(&agyBin, "agy", "agy", "agy CLI executable path (used to auto-detect cheapest relay model)")
	fs.StringVar(&codexBin, "codex", "codex", "Codex CLI executable path")
	fs.StringVar(&codexModel, "codex-model", "", "default Codex model override (empty = follow ~/.codex/config.toml)")
	fs.StringVar(&relayModel, "relay-model", "auto", "agy model for Codex single-step relay: auto (lightweight preference from `agy models`), inherit, or an explicit `agy models` ID")
	fs.StringVar(&sandbox, "sandbox", "", "optional Codex sandbox override (empty = follow ~/.codex/config.toml)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	resolvedCodex, err := exec.LookPath(codexBin)
	if err != nil {
		return fmt.Errorf("codex executable not found (%s): %w", codexBin, err)
	}
	if resolvedCodex, err = filepath.Abs(resolvedCodex); err != nil {
		return err
	}
	resolvedAgy := ""
	if p, err := exec.LookPath(agyBin); err == nil {
		if abs, err := filepath.Abs(p); err == nil {
			resolvedAgy = abs
		}
	}

	// Auto-select cheapest agy model or validate explicit --relay-model against live `agy models`.
	// Never silently degrade "auto" to "inherit" (which could burn an expensive primary model).
	reqRelay := strings.TrimSpace(relayModel)
	explicitInherit := strings.EqualFold(reqRelay, "inherit") || strings.EqualFold(reqRelay, "none") || strings.EqualFold(reqRelay, "off")
	var chosenRelay string
	var autoPicked bool
	if !explicitInherit {
		if resolvedAgy == "" {
			return fmt.Errorf("agy executable not found (%s): cannot verify cheapest relay model (pass --agy or explicitly opt in with --relay-model=inherit)", agyBin)
		}
		agyModels, qerr := QueryAgyModels(context.Background(), resolvedAgy)
		if qerr != nil {
			return fmt.Errorf("cannot query `%s models` to pick a cheap relay model: %w (check agy login, or explicitly opt in with --relay-model=inherit)", resolvedAgy, qerr)
		}
		chosenRelay, autoPicked, err = resolveRelayModel(reqRelay, agyModels)
		if err != nil {
			return err
		}
	}

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return err
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	home, err = realDir(home)
	if err != nil {
		return err
	}

	cfgDir := filepath.Join(home, ".gemini", "config")
	skillTargetDir := filepath.Join(cfgDir, "skills", "agy-codex-swarm")
	if err := os.MkdirAll(skillTargetDir, 0700); err != nil {
		return err
	}

	// Merge into ~/.gemini/config/hooks.json without touching user's other namespaces.
	hooksPath := filepath.Join(cfgDir, "hooks.json")
	hooksDoc, err := readHooks(hooksPath)
	if err != nil {
		return err
	}
	hooksDoc[hookNamespace] = buildGlobalHookSpec(exe)
	encodedHooks, err := json.MarshalIndent(hooksDoc, "", "  ")
	if err != nil {
		return err
	}

	// Install global skill.
	if err := atomicWriteFile(filepath.Join(skillTargetDir, "SKILL.md"), []byte(embeddedSkill)); err != nil {
		return err
	}

	// Write config file.
	cfg := installedConfig{
		AgyBin:     resolvedAgy,
		CodexBin:   resolvedCodex,
		CodexModel: codexModel,
		RelayModel: chosenRelay,
		Sandbox:    sandbox,
	}
	if explicitInherit {
		cfg.RelayModel = "inherit"
	}
	encodedCfg, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	cfgPath := filepath.Join(home, configFileRel)
	if err := atomicWriteFile(cfgPath, append(encodedCfg, '\n')); err != nil {
		return err
	}

	// Publish hooks only once the daemon configuration is ready.
	if err := atomicWriteFile(hooksPath, append(encodedHooks, '\n')); err != nil {
		return err
	}

	fmt.Printf("Installed agy-codex-swarm for normal `agy`:\n")
	fmt.Printf("  Hooks:       %s (namespace %q)\n", hooksPath, hookNamespace)
	fmt.Printf("  Skill:       %s\n", filepath.Join(skillTargetDir, "SKILL.md"))
	fmt.Printf("  Config:      %s\n", cfgPath)
	fmt.Printf("  Codex:       %s (sandbox/model follow ~/.codex/config.toml unless overridden)\n", resolvedCodex)
	switch {
	case chosenRelay != "" && autoPicked:
		fmt.Printf("  Relay model: %s (auto-selected lightweight model from `agy models`)\n", chosenRelay)
	case chosenRelay != "":
		fmt.Printf("  Relay model: %s (verified against `agy models`)\n", chosenRelay)
	default:
		fmt.Printf("  Relay model: inherit (explicitly opted in)\n")
	}
	fmt.Printf("\nNow just run `agy` in any project and use `/swarm ...` with workers named `codex` or `codex-*`.\n")
	return nil
}

// runUninstall cleanly removes global hooks, skill, and config without affecting user's other hooks.
func runUninstall() error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	home, err = realDir(home)
	if err != nil {
		return err
	}
	cfgDir := filepath.Join(home, ".gemini", "config")
	hooksPath := filepath.Join(cfgDir, "hooks.json")

	doc, err := readHooks(hooksPath)
	if err != nil {
		return err
	}
	if _, ok := doc[hookNamespace]; ok {
		delete(doc, hookNamespace)
		if len(doc) == 0 {
			if err := os.Remove(hooksPath); err != nil {
				return err
			}
		} else {
			raw, err := json.MarshalIndent(doc, "", "  ")
			if err != nil {
				return err
			}
			if err := atomicWriteFile(hooksPath, append(raw, '\n')); err != nil {
				return err
			}
		}
	}
	skillDir := filepath.Join(cfgDir, "skills", "agy-codex-swarm")
	for _, path := range []string{filepath.Join(skillDir, "SKILL.md"), filepath.Join(home, configFileRel)} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := os.Remove(skillDir); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) {
		return err
	}
	fmt.Println("Uninstalled agy-codex-swarm global hooks, skill, and config.")
	return nil
}

// runStatus inspects installation state, live Codex models, and active swarm daemons.
func runStatus() error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	home, err = realDir(home)
	if err != nil {
		return err
	}

	hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
	doc, err := readHooks(hooksPath)
	if err != nil {
		return err
	}
	installed := doc[hookNamespace] != nil
	fmt.Printf("Global install: %v (%s)\n", installed, hooksPath)
	cfg, err := loadInstalledConfig(home)
	if err != nil {
		if installed || !errors.Is(err, os.ErrNotExist) {
			return err
		}
		cfg.CodexBin = "codex"
	}
	fmt.Printf("Codex binary:   %s\n", cfg.CodexBin)
	if cfg.CodexModel != "" {
		fmt.Printf("Default model:  %s\n", cfg.CodexModel)
	} else {
		fmt.Printf("Default model:  (follow ~/.codex/config.toml)\n")
	}
	if cfg.Sandbox != "" {
		fmt.Printf("Sandbox:        %s\n", cfg.Sandbox)
	} else {
		fmt.Printf("Sandbox:        (follow ~/.codex/config.toml)\n")
	}
	if cfg.RelayModel != "" {
		relayStatus := cfg.RelayModel
		if agyModels, err := QueryAgyModels(context.Background(), cfg.AgyBin); err == nil && len(agyModels) > 0 {
			if _, _, verr := resolveRelayModel(cfg.RelayModel, agyModels); verr != nil {
				relayStatus += " (WARNING: no longer listed in `agy models`, run `agy-codex-swarm install` to refresh)"
			} else if best, ok := pickCheapestRelayModel(agyModels); ok && best.ID == cfg.RelayModel {
				relayStatus += " (preferred lightweight model)"
			} else {
				relayStatus += " (verified)"
			}
		}
		fmt.Printf("Relay model:    %s\n", relayStatus)
	} else {
		fmt.Printf("Relay model:    (inherit coordinator model; run `agy-codex-swarm install` to select a lightweight relay)\n")
	}

	if models, err := QueryCodexModels(context.Background(), cfg.CodexBin); err == nil && len(models) > 0 {
		fmt.Printf("\nAvailable Codex models (%d):\n", len(models))
		for _, m := range models {
			def := ""
			if m.IsDefault {
				def = " [default]"
			}
			eff := ""
			if len(m.Efforts) > 0 {
				eff = " (" + strings.Join(m.Efforts, ", ") + ")"
			}
			fmt.Printf("  - %s%s%s\n", m.ID, def, eff)
		}
	}

	root := daemonRootDir()
	entries, _ := os.ReadDir(root)
	var active []daemonMeta
	for _, e := range entries {
		if !e.IsDir() || e.Name() == "by-cid" {
			continue
		}
		var meta daemonMeta
		if raw, err := os.ReadFile(filepath.Join(root, e.Name(), "meta.json")); err == nil && json.Unmarshal(raw, &meta) == nil {
			if pidAlive(meta.DaemonPID) {
				active = append(active, meta)
			}
		}
	}
	fmt.Printf("\nActive swarm daemons: %d\n", len(active))
	for _, m := range active {
		fmt.Printf("  - root=%s agy_pid=%d daemon_pid=%d project=%s\n", m.ShortID, m.AgyPID, m.DaemonPID, m.Project)
	}
	return nil
}

func pidAlive(pid int) bool {
	if pid <= 1 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// runDaemon implements the detached per-swarm background daemon lazily spawned by `_hook`.
func runDaemon(args []string) error {
	fs := flag.NewFlagSet("agy-codex-swarm _daemon", flag.ContinueOnError)
	var dir, rootCID, artifactDir, project string
	var agyPID int
	fs.StringVar(&dir, "dir", "", "daemon state directory")
	fs.StringVar(&rootCID, "root", "", "coordinator conversation ID")
	fs.StringVar(&artifactDir, "artifact", "", "coordinator artifact directory")
	fs.StringVar(&project, "project", ".", "project working directory")
	fs.IntVar(&agyPID, "agy-pid", 0, "parent agy process PID to watch")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if dir == "" || !uuidPattern.MatchString(rootCID) {
		return errors.New("missing daemon dir or root conversation ID")
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	home, err = realDir(home)
	if err != nil {
		return err
	}
	cfg, err := loadInstalledConfig(home)
	if err != nil {
		return err
	}

	if p, err := realDir(project); err == nil {
		project = p
	}
	if err := ensurePrivateDir(dir); err != nil {
		return err
	}

	// Single-instance advisory lock for this swarm daemon.
	lockFile, err := os.OpenFile(filepath.Join(dir, "daemon.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil // Another daemon instance already owns this swarm.
	}
	defer syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)

	sockPath := filepath.Join(dir, "s.sock")
	keyFile := filepath.Join(dir, "hook.key")
	_ = os.Remove(sockPath)

	key := randHex(32)
	if err := atomicWriteFile(keyFile, []byte(key+"\n")); err != nil {
		return err
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer stopSig()
	ctx, cancel := context.WithCancelCause(sigCtx)
	defer cancel(nil)

	opts := options{
		project:    project,
		agy:        cfg.AgyBin,
		codex:      cfg.CodexBin,
		codexModel: cfg.CodexModel,
		relayModel: cfg.RelayModel,
		sandbox:    cfg.Sandbox,
	}
	brainDir := filepath.Join(home, ".gemini", "antigravity-cli", "brain")
	orch := NewOrchestrator(ctx, cancel, opts, brainDir, nil)
	orch.stateDir = dir
	orch.bindingDir = bindingDir(home)
	if err := ensurePrivateDir(orch.bindingDir); err != nil {
		return err
	}
	orch.BindCoordinator(rootCID, artifactDir)
	if err := orch.restoreWorkers(); err != nil {
		return err
	}

	srv, err := startHookServer(sockPath, key, orch.HandleHook)
	if err != nil {
		return err
	}

	shortID := filepath.Base(dir)
	meta := daemonMeta{
		RootCID:   rootCID,
		ShortID:   shortID,
		AgyPID:    agyPID,
		DaemonPID: os.Getpid(),
		Socket:    sockPath,
		KeyFile:   keyFile,
		Project:   project,
		SwarmDir:  orch.board.Dir(),
	}
	if err := atomicWriteFile(filepath.Join(dir, "meta.json"), []byte(jsonString(meta)+"\n")); err != nil {
		srv.Close()
		return err
	}
	_ = registerCIDMapping(daemonRootDir(), rootCID, shortID)

	defer func() {
		srv.Close()
		orch.Close()
		cleanupDaemonMappings(daemonRootDir(), shortID)
		_ = os.RemoveAll(dir)
	}()

	// Watch parent agy PID so the daemon exits automatically as soon as agy closes.
	if agyPID > 1 {
		go func() {
			t := time.NewTicker(1 * time.Second)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					if !pidAlive(agyPID) {
						cancel(errors.New("parent agy exited"))
						return
					}
				}
			}
		}()
	}

	<-ctx.Done()
	return nil
}

func registerCIDMapping(root, cid, shortID string) error {
	byCID := filepath.Join(root, "by-cid")
	if err := ensurePrivateDir(byCID); err != nil {
		return err
	}
	return atomicWriteFile(filepath.Join(byCID, cid), []byte(shortID+"\n"))
}

func cleanupDaemonMappings(root, shortID string) {
	byCID := filepath.Join(root, "by-cid")
	entries, err := os.ReadDir(byCID)
	if err != nil {
		return
	}
	for _, e := range entries {
		p := filepath.Join(byCID, e.Name())
		if raw, err := os.ReadFile(p); err == nil && strings.TrimSpace(string(raw)) == shortID {
			_ = os.Remove(p)
		}
	}
}

func lookupDaemonByCID(root, cid string) (daemonMeta, bool) {
	raw, err := os.ReadFile(filepath.Join(root, "by-cid", cid))
	if err != nil {
		return daemonMeta{}, false
	}
	shortID := strings.TrimSpace(string(raw))
	if shortID == "" {
		return daemonMeta{}, false
	}
	meta, ok := loadLiveDaemonMeta(filepath.Join(root, shortID))
	if !ok {
		dir := filepath.Join(root, shortID)
		if _, err := os.Stat(workerMarker(dir, cid)); err == nil {
			return daemonMeta{KeyFile: filepath.Join(dir, "hook.key")}, false
		}
		_ = os.Remove(filepath.Join(root, "by-cid", cid))
		return daemonMeta{}, false
	}
	return meta, true
}

func loadLiveDaemonMeta(dir string) (daemonMeta, bool) {
	var meta daemonMeta
	raw, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil || json.Unmarshal(raw, &meta) != nil {
		return daemonMeta{}, false
	}
	if !pidAlive(meta.DaemonPID) {
		return daemonMeta{}, false
	}
	if _, err := os.Stat(meta.Socket); err != nil {
		return daemonMeta{}, false
	}
	return meta, true
}

// discoverDaemonForMember scans active daemon directories to find which swarm's
// members.json owns convID, caching the mapping in by-cid/ for O(1) future lookups.
func discoverDaemonForMember(root, convID string) (daemonMeta, bool) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return daemonMeta{}, false
	}
	for _, e := range entries {
		if !e.IsDir() || e.Name() == "by-cid" {
			continue
		}
		meta, ok := loadLiveDaemonMeta(filepath.Join(root, e.Name()))
		if !ok {
			continue
		}
		if convID == meta.RootCID {
			_ = registerCIDMapping(root, convID, meta.ShortID)
			return meta, true
		}
		_, members, err := readMembersFile(filepath.Join(meta.SwarmDir, "members.json"))
		if err != nil {
			continue
		}
		for _, m := range members {
			if m.ConversationID == convID {
				_ = registerCIDMapping(root, convID, meta.ShortID)
				return meta, true
			}
		}
	}
	return daemonMeta{}, false
}

// ensureDaemonForSwarm lazily spawns (or connects to) the per-swarm daemon for rootCID.
func ensureDaemonForSwarm(root string, ev HookEvent) (daemonMeta, error) {
	if !uuidPattern.MatchString(ev.ConversationID) {
		return daemonMeta{}, errors.New("invalid conversation ID")
	}
	if err := ensurePrivateDir(root); err != nil {
		return daemonMeta{}, err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return daemonMeta{}, err
	}
	if _, err := loadInstalledConfig(home); err != nil {
		return daemonMeta{}, err
	}
	shortID := ev.ConversationID[:12]
	dir := filepath.Join(root, shortID)
	if err := ensurePrivateDir(dir); err != nil {
		return daemonMeta{}, err
	}

	// Fast path without locking if already live.
	if meta, ok := loadLiveDaemonMeta(dir); ok {
		_ = registerCIDMapping(root, ev.ConversationID, shortID)
		return meta, nil
	}

	// Serialize concurrent daemon spawns (e.g. parallel swarm(add) calls).
	lockFile, err := os.OpenFile(filepath.Join(dir, "spawn.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return daemonMeta{}, err
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return daemonMeta{}, err
	}
	defer syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)

	if meta, ok := loadLiveDaemonMeta(dir); ok {
		_ = registerCIDMapping(root, ev.ConversationID, shortID)
		return meta, nil
	}

	exe, err := os.Executable()
	if err != nil {
		return daemonMeta{}, err
	}
	project := ev.Cwd
	if project == "" {
		project = "."
	}
	agyPID := os.Getppid()
	cmd := exec.Command(exe, "_daemon",
		"--dir", dir,
		"--root", ev.ConversationID,
		"--artifact", ev.ArtifactDir,
		"--project", project,
		"--agy-pid", strconv.Itoa(agyPID),
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	if err := cmd.Start(); err != nil {
		return daemonMeta{}, err
	}
	_ = cmd.Process.Release()

	// Wait briefly until the daemon's Unix socket accepts connections.
	sockPath := filepath.Join(dir, "s.sock")
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if meta, ok := loadLiveDaemonMeta(dir); ok {
			if conn, err := net.DialTimeout("unix", sockPath, 150*time.Millisecond); err == nil {
				_ = conn.Close()
				_ = registerCIDMapping(root, ev.ConversationID, shortID)
				return meta, nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return daemonMeta{}, errors.New("timed out waiting for swarm daemon")
}
