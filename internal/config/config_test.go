package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gateway.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const baseYAML = `
server:
  addr: ":8080"
providers:
  - name: mock
    base_url: ${TEST_MOCK_URL:-http://localhost:9000/v1}
    api_keys: ["${TEST_MOCK_KEY}", "${TEST_UNSET_KEY}"]
    timeouts:
      ttft: 2s
models:
  - name: mock-chat
    targets:
      - provider: mock
        model: mock-1
`

func TestLoadExpandsEnvAndAppliesOverrides(t *testing.T) {
	t.Setenv("TEST_MOCK_KEY", "secret")
	t.Setenv("GATEWAY_SERVER__ADDR", ":9999")
	t.Setenv("GATEWAY_SERVER__SHUTDOWN_TIMEOUT", "7s")

	cfg, err := config.Load(writeConfig(t, baseYAML))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Addr != ":9999" {
		t.Errorf("addr = %q, env override not applied", cfg.Server.Addr)
	}
	if cfg.Server.ShutdownTimeout != 7*time.Second {
		t.Errorf("shutdown_timeout = %s, want 7s", cfg.Server.ShutdownTimeout)
	}
	p := cfg.Providers[0]
	if p.BaseURL != "http://localhost:9000/v1" {
		t.Errorf("base_url = %q, default value not applied", p.BaseURL)
	}
	if keys := p.UsableKeys(); len(keys) != 1 || keys[0].Secret != "secret" || keys[0].ID != "0" {
		t.Errorf("usable keys = %v, want [secret]", keys)
	}
	if p.Timeouts.TTFT != 2*time.Second || p.Timeouts.Idle != 30*time.Second || p.Timeouts.Total != 300*time.Second {
		t.Errorf("timeouts = %+v", p.Timeouts)
	}
	if p.Type != config.ProviderTypeOpenAICompatible {
		t.Errorf("type default not applied: %q", p.Type)
	}
}

func TestValidateRejectsUnknownProvider(t *testing.T) {
	bad := strings.Replace(baseYAML, "provider: mock", "provider: ghost", 1)
	_, err := config.Load(writeConfig(t, bad))
	if err == nil || !strings.Contains(err.Error(), `unknown provider "ghost"`) {
		t.Fatalf("expected unknown provider error, got %v", err)
	}
}

func TestIdleDefaultNeverExceedsTotal(t *testing.T) {
	short := strings.Replace(baseYAML, "ttft: 2s", "ttft: 2s\n      total: 10s", 1)
	cfg, err := config.Load(writeConfig(t, short))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Providers[0].Timeouts.Idle; got != 10*time.Second {
		t.Errorf("idle = %s, want default capped at total (10s)", got)
	}
}

func TestAdminTokenTooShortIsRejected(t *testing.T) {
	t.Setenv("GATEWAY_ADMIN__TOKEN", "admin")
	_, err := config.Load(writeConfig(t, baseYAML))
	if err == nil || !strings.Contains(err.Error(), "admin.token") {
		t.Fatalf("expected admin.token error, got %v", err)
	}
}

func TestTargetParams(t *testing.T) {
	withParams := strings.Replace(baseYAML, "        model: mock-1", "        model: mock-1\n        params: { thinking: { type: disabled } }", 1)
	cfg, err := config.Load(writeConfig(t, withParams))
	if err != nil {
		t.Fatal(err)
	}
	if th, ok := cfg.Models[0].Targets[0].Params["thinking"].(map[string]any); !ok || th["type"] != "disabled" {
		t.Fatalf("params not parsed: %#v", cfg.Models[0].Targets[0].Params)
	}
	reserved := strings.Replace(baseYAML, "        model: mock-1", "        model: mock-1\n        params: { stream: true }", 1)
	if _, err := config.Load(writeConfig(t, reserved)); err == nil || !strings.Contains(err.Error(), "params.stream is reserved") {
		t.Fatalf("expected reserved param error, got %v", err)
	}
}

func TestWarningWhenFallbackCannotHappen(t *testing.T) {
	twoTargets := strings.Replace(baseYAML, `      - provider: mock
        model: mock-1
`, `      - provider: mock
        model: mock-1
      - provider: mock
        model: mock-2
`, 1)
	cfg, err := config.Load(writeConfig(t, twoTargets))
	if err != nil {
		t.Fatal(err)
	}
	if w := fallbackWarnings(cfg); len(w) != 1 {
		t.Fatalf("warnings = %v, want one about fallback (primary total == default model timeout)", cfg.Warnings())
	}
	withTimeout := strings.Replace(twoTargets, "  - name: mock-chat\n", "  - name: mock-chat\n    timeout: 400s\n", 1)
	cfg, err = config.Load(writeConfig(t, withTimeout))
	if err != nil {
		t.Fatal(err)
	}
	if w := fallbackWarnings(cfg); len(w) != 0 {
		t.Fatalf("model timeout above the primary's total must not warn: %v", w)
	}
}

func fallbackWarnings(cfg *config.Config) []string {
	var out []string
	for _, w := range cfg.Warnings() {
		if strings.Contains(w, "fallback cannot happen") {
			out = append(out, w)
		}
	}
	return out
}

func TestSemanticLanguages(t *testing.T) {
	cfg, err := config.Load(writeConfig(t, baseYAML))
	if err != nil {
		t.Fatal(err)
	}
	if got := *cfg.Cache.Embedding.SemanticLanguages; len(got) != 1 || got[0] != "en" {
		t.Errorf("default semantic_languages = %v, want [en]", got)
	}
	cfg, err = config.Load(writeConfig(t, baseYAML+"cache:\n  embedding:\n    semantic_languages: [en, zh]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := *cfg.Cache.Embedding.SemanticLanguages; len(got) != 2 {
		t.Errorf("semantic_languages = %v, want [en zh]", got)
	}
	cfg, err = config.Load(writeConfig(t, baseYAML+"cache:\n  embedding:\n    semantic_languages: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := *cfg.Cache.Embedding.SemanticLanguages; len(got) != 0 {
		t.Errorf("explicit [] = %v, want empty (no language uses the semantic cache)", got)
	}
	if _, err := config.Load(writeConfig(t, baseYAML+"cache:\n  embedding:\n    semantic_languages: [ja]\n")); err == nil {
		t.Error("an undetected language must be rejected")
	}
}
