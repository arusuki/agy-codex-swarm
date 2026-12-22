package main

import (
	"os"
	"path/filepath"
	"testing"
)

// Captured from the non-TTY stdout of agy 1.5.18 with an isolated HOME.
func TestReviewModelCatalogTab(t *testing.T) {
	rows := parseAgyModelsOutput("gemini-4-hydrogen-low\tGemini 4 Hydrogen (Low)\n")
	if id, _, err := resolveRelayModel("auto", rows); err != nil || id != "gemini-4-hydrogen-low" {
		t.Fatalf("id=%q rows=%v err=%v", id, rows, err)
	}
}

func TestConfigRequiresExplicitInheritance(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, configFileRel)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"", "{", `{"codex_bin":"/bin/true"}`, `{"codex_bin":"/bin/true","relay_model":"  "}`} {
		if raw != "" {
			if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := loadInstalledConfig(home); err == nil {
			t.Errorf("accepted missing/malformed relay policy %q", raw)
		}
	}
	t.Setenv("HOME", home)
	if err := runInstall([]string{"--codex", "/usr/bin/true", "--relay-model", "inherit"}); err != nil {
		t.Fatal(err)
	}
	if cfg, err := loadInstalledConfig(home); err != nil || cfg.RelayModel != "" {
		t.Fatalf("explicit inherit rejected: %+v %v", cfg, err)
	}
}

func TestHookFilesPreservedOnErrors(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	path := filepath.Join(home, ".gemini", "config", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"null", "{invalid"} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if err := runInstall([]string{"--codex", "/usr/bin/true", "--relay-model", "inherit"}); err == nil {
			t.Error("invalid user hooks were accepted")
		}
		if err := runUninstall(); err == nil {
			t.Error("uninstall reported false success")
		}
		b, err := os.ReadFile(path)
		if err != nil || string(b) != raw {
			t.Fatal("existing hooks changed")
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := runUninstall(); err == nil {
		t.Fatal("hooks read error ignored")
	}
}
