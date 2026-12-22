package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

//go:embed skills/agy-codex-swarm/SKILL.md
var embeddedSkill string

const (
	hookNamespace = "agy-codex-swarm"
	skillRelPath  = "skills/agy-codex-swarm"
)

// frontEnv describes how hooks and the session skill are injected into agy.
type frontEnv struct {
	cwd            string
	geminiDir      string // non-empty when using zero-pollution --gemini_dir overlay
	supportsNoSrv  bool
	fallbackAgents string // non-empty only when fallback created <cwd>/.agents
	fallbackInfo   os.FileInfo
	fallbackFiles  map[string]string
	fallbackDirs   []os.FileInfo
}

func probeAgyCapabilities(ctx context.Context, agyBin, tmpDir string) (supportsGeminiDir, supportsNoServer bool) {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// Check --help for --no-server (added in agy 1.6+).
	helpCmd := exec.CommandContext(probeCtx, agyBin, "--help")
	helpCmd.Dir = tmpDir
	helpCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + tmpDir, "AGY_CLI_DISABLE_AUTO_UPDATE=true"}
	if out, err := helpCmd.CombinedOutput(); err == nil && strings.Contains(string(out), "--no-server") {
		supportsNoServer = true
	}

	// Check --gemini_dir support without touching user HOME.
	probeGem := filepath.Join(tmpDir, "probe-gem")
	_ = os.MkdirAll(probeGem, 0700)
	verCmd := exec.CommandContext(probeCtx, agyBin, "--gemini_dir", probeGem, "--version")
	verCmd.Dir = tmpDir
	verCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + tmpDir, "AGY_CLI_DISABLE_AUTO_UPDATE=true"}
	if err := verCmd.Run(); err == nil {
		supportsGeminiDir = true
	}
	return supportsGeminiDir, supportsNoServer
}

func buildHookSpec(exe, socket, keyFile, sessionID string, preInvTimeoutSec int) obj {
	cmdStr := "exec " + shellQuote(exe) + " _hook " + shellQuote(socket) + " " + shellQuote(keyFile) + " " + shellQuote(sessionID)
	shortHook := obj{"type": "command", "command": cmdStr, "timeout": 15}
	longHook := obj{"type": "command", "command": cmdStr, "timeout": preInvTimeoutSec}
	return obj{
		"SessionStart":   []obj{shortHook},
		"PreInvocation":  []obj{longHook},
		"PostInvocation": []obj{shortHook},
		"PreToolUse":     []obj{{"matcher": ".*", "hooks": []obj{shortHook}}},
		"PostToolUse":    []obj{{"matcher": "^(post_message|read_board|swarm|swarm_wait)$", "hooks": []obj{shortHook}}},
		"Stop":           []obj{shortHook},
	}
}

// prepareFrontEnv sets up session hooks & skill cleanly.
// Primary path uses --gemini_dir overlay so $project is never modified.
// Fallback path creates a temporary .agents only when --gemini_dir is unavailable.
func prepareFrontEnv(ctx context.Context, o options, runDir, realHome, socket, keyFile, sessionID string) (*frontEnv, error) {
	supportsGemDir, supportsNoSrv := probeAgyCapabilities(ctx, o.agy, runDir)
	preInvTimeout := max(300, int(o.timeout.Seconds())+60)
	hookEntry := buildHookSpec(o.exe, socket, keyFile, sessionID, preInvTimeout)

	fe := &frontEnv{
		cwd:           o.project,
		supportsNoSrv: supportsNoSrv,
		fallbackFiles: map[string]string{},
	}

	if supportsGemDir {
		gemDir := filepath.Join(runDir, "gemini")
		if err := buildGeminiOverlay(realHome, gemDir, hookEntry); err != nil {
			return nil, err
		}
		fe.geminiDir = gemDir
		return fe, nil
	}

	// Fallback if a future agy drops --gemini_dir.
	if err := prepareFallbackAgents(fe, runDir, hookEntry); err != nil {
		return nil, err
	}
	return fe, nil
}

// buildGeminiOverlay creates <gemDir> with:
//   - antigravity-cli -> symlink to real ~/.gemini/antigravity-cli (preserves login, brain, settings)
//   - config/* -> symlinks to user's existing ~/.gemini/config/* (preserving user plugins/MCP)
//   - config/hooks.json -> merged copy adding our session-scoped namespace
//   - config/skills/agy-codex-swarm/SKILL.md -> embedded swarm skill
func buildGeminiOverlay(realHome, gemDir string, hookEntry obj) error {
	realGem := filepath.Join(realHome, ".gemini")
	realCLI := filepath.Join(realGem, "antigravity-cli")
	if err := os.MkdirAll(realCLI, 0700); err != nil {
		return err
	}
	cfgDir := filepath.Join(gemDir, "config")
	if err := os.MkdirAll(cfgDir, 0700); err != nil {
		return err
	}
	if err := os.Symlink(realCLI, filepath.Join(gemDir, "antigravity-cli")); err != nil {
		return err
	}

	// Mirror any other top-level entries in real ~/.gemini (except antigravity-cli and config).
	if entries, err := os.ReadDir(realGem); err == nil {
		for _, e := range entries {
			name := e.Name()
			if name == "antigravity-cli" || name == "config" {
				continue
			}
			_ = os.Symlink(filepath.Join(realGem, name), filepath.Join(gemDir, name))
		}
	}

	// Mirror user's ~/.gemini/config/* entries except hooks.json and skills.
	realCfg := filepath.Join(realGem, "config")
	if entries, err := os.ReadDir(realCfg); err == nil {
		for _, e := range entries {
			name := e.Name()
			if name == "hooks.json" || name == "skills" {
				continue
			}
			_ = os.Symlink(filepath.Join(realCfg, name), filepath.Join(cfgDir, name))
		}
	}

	// Merge hooks.json without touching user's real file.
	mergedHooks := obj{}
	if raw, err := os.ReadFile(filepath.Join(realCfg, "hooks.json")); err == nil {
		_ = json.Unmarshal(raw, &mergedHooks)
	}
	mergedHooks[hookNamespace] = hookEntry
	if err := writePrivateFile(filepath.Join(cfgDir, "hooks.json"), []byte(jsonString(mergedHooks)+"\n")); err != nil {
		return err
	}

	// Mirror user skills and inject session skill.
	skillsDir := filepath.Join(cfgDir, "skills")
	if err := os.MkdirAll(skillsDir, 0700); err != nil {
		return err
	}
	if entries, err := os.ReadDir(filepath.Join(realCfg, "skills")); err == nil {
		for _, e := range entries {
			if e.Name() == "agy-codex-swarm" {
				continue
			}
			_ = os.Symlink(filepath.Join(realCfg, "skills", e.Name()), filepath.Join(skillsDir, e.Name()))
		}
	}
	sessionSkillDir := filepath.Join(skillsDir, "agy-codex-swarm")
	if err := os.MkdirAll(sessionSkillDir, 0700); err != nil {
		return err
	}
	return writePrivateFile(filepath.Join(sessionSkillDir, "SKILL.md"), []byte(embeddedSkill))
}

func prepareFallbackAgents(fe *frontEnv, runDir string, hookEntry obj) error {
	cfg := filepath.Join(fe.cwd, ".agents")
	if err := os.Mkdir(cfg, 0700); err != nil {
		if !os.IsExist(err) && !os.IsPermission(err) {
			return err
		}
		fe.cwd = filepath.Join(runDir, "front")
		cfg = filepath.Join(fe.cwd, ".agents")
		if err := os.MkdirAll(cfg, 0700); err != nil {
			return err
		}
	}
	info, err := os.Lstat(cfg)
	if err != nil {
		return err
	}
	fe.fallbackAgents = cfg
	fe.fallbackInfo = info

	for _, rel := range []string{"skills", skillRelPath} {
		p := filepath.Join(cfg, rel)
		if err := os.Mkdir(p, 0700); err != nil {
			return err
		}
		st, err := os.Lstat(p)
		if err != nil {
			return err
		}
		fe.fallbackDirs = append(fe.fallbackDirs, st)
	}

	hooksDoc := obj{hookNamespace: hookEntry}
	files := map[string]string{
		".gitignore":               "/.gitignore\n/hooks.json\n/" + skillRelPath + "/SKILL.md\n",
		"hooks.json":               jsonString(hooksDoc) + "\n",
		skillRelPath + "/SKILL.md": embeddedSkill,
	}
	for rel, content := range files {
		if err := writePrivateFile(filepath.Join(cfg, rel), []byte(content)); err != nil {
			return err
		}
		fe.fallbackFiles[rel] = content
	}
	return nil
}

// Cleanup removes any temporary .agents files created in fallback mode (never touches user files).
func (fe *frontEnv) Cleanup() {
	if fe == nil || fe.fallbackAgents == "" || fe.fallbackInfo == nil {
		return
	}
	st, err := os.Lstat(fe.fallbackAgents)
	if err != nil || !os.SameFile(st, fe.fallbackInfo) {
		return
	}
	dirs := []string{"skills", skillRelPath}
	owned := 0
	for i, wantInfo := range fe.fallbackDirs {
		cur, err := os.Lstat(filepath.Join(fe.fallbackAgents, dirs[i]))
		if err != nil || !cur.IsDir() || !os.SameFile(cur, wantInfo) {
			break
		}
		owned++
	}
	for rel, want := range fe.fallbackFiles {
		if rel == skillRelPath+"/SKILL.md" && owned != len(dirs) {
			continue
		}
		p := filepath.Join(fe.fallbackAgents, rel)
		if cur, err := os.Lstat(p); err == nil && cur.Mode().IsRegular() {
			if have, err := os.ReadFile(p); err == nil && string(have) == want {
				_ = os.Remove(p)
			}
		}
	}
	for i := owned - 1; i >= 0; i-- {
		_ = os.Remove(filepath.Join(fe.fallbackAgents, dirs[i]))
	}
	_ = os.Remove(fe.fallbackAgents)
}

func writePrivateFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	return errors.Join(werr, f.Close())
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}
