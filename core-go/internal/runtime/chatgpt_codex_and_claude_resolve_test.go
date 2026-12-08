package runtime

import (
	"os"
	"path/filepath"
	goruntime "runtime"
	"testing"
)

func writeFakeExec(t *testing.T, p string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestResolveCodexBinaryDetailFallbacks(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix executable mode test")
	}

	// 1. ChatGPT.app bundled bin/codex.
	tmp1 := t.TempDir()
	emptyBin := filepath.Join(tmp1, "empty-bin")
	_ = os.MkdirAll(emptyBin, 0o755)
	appsDir := filepath.Join(tmp1, "Apps")
	chatGPTBin := filepath.Join(appsDir, "ChatGPT.app", "Contents", "Resources", "codex-cli", "bin", "codex")
	writeFakeExec(t, chatGPTBin)

	t.Setenv("HOME", tmp1)
	t.Setenv("PATH", emptyBin)
	t.Setenv("LAP_CODEX_BIN", "")
	t.Setenv("CODEX_HOME", filepath.Join(tmp1, "codex-home"))
	t.Setenv("LAP_CODEX_SKIP_APP_BUNDLE", "")
	t.Setenv("LAP_CODEX_APP_SEARCH_DIRS", appsDir)

	gotBin, gotSrc := ResolveCodexBinaryDetail()
	if gotBin != chatGPTBin || gotSrc != "chatgpt_bundle" {
		t.Fatalf("expected ChatGPT.app bin (%s, chatgpt_bundle), got (%q, %q)", chatGPTBin, gotBin, gotSrc)
	}

	// 2. ChatGPT.app CodexCLI.app/Contents/MacOS/codex when bin/codex is absent.
	_ = os.Remove(chatGPTBin)
	chatGPTMacOS := filepath.Join(appsDir, "ChatGPT.app", "Contents", "Resources", "codex-cli", "CodexCLI.app", "Contents", "MacOS", "codex")
	writeFakeExec(t, chatGPTMacOS)
	gotBin, gotSrc = ResolveCodexBinaryDetail()
	if gotBin != chatGPTMacOS || gotSrc != "chatgpt_bundle" {
		t.Fatalf("expected CodexCLI.app bin (%s, chatgpt_bundle), got (%q, %q)", chatGPTMacOS, gotBin, gotSrc)
	}

	// 3. Codex.app bundle fallback.
	_ = os.Remove(chatGPTMacOS)
	codexAppBin := filepath.Join(appsDir, "Codex.app", "Contents", "Resources", "codex")
	writeFakeExec(t, codexAppBin)
	gotBin, gotSrc = ResolveCodexBinaryDetail()
	if gotBin != codexAppBin || gotSrc != "desktop_bundle" {
		t.Fatalf("expected Codex.app bin (%s, desktop_bundle), got (%q, %q)", codexAppBin, gotBin, gotSrc)
	}

	// 4. CODEX_HOME/packages/standalone/current/bin/codex takes precedence over app bundle.
	pkgBin := filepath.Join(tmp1, "codex-home", "packages", "standalone", "current", "bin", "codex")
	writeFakeExec(t, pkgBin)
	gotBin, gotSrc = ResolveCodexBinaryDetail()
	if gotBin != pkgBin || gotSrc != "codex_package" {
		t.Fatalf("expected codex package bin (%s, codex_package), got (%q, %q)", pkgBin, gotBin, gotSrc)
	}
}

func TestResolveClaudeBinaryDetailOneAndTwoLevelBundles(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix executable mode test")
	}

	// 1-level layout: claude-code/<version>/claude.
	tmp1 := t.TempDir()
	emptyBin := filepath.Join(tmp1, "empty-bin")
	_ = os.MkdirAll(emptyBin, 0o755)
	appSupport1 := filepath.Join(tmp1, "ClaudeAppSupport")
	oneLevel := filepath.Join(appSupport1, "claude-code", "2.1.10", "claude")
	writeFakeExec(t, oneLevel)

	t.Setenv("HOME", tmp1)
	t.Setenv("PATH", emptyBin)
	t.Setenv("LAP_CLAUDE_BIN", "")
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", appSupport1)

	gotBin, gotSrc := ResolveClaudeBinaryDetail()
	if gotBin != oneLevel || gotSrc != "desktop_bundle" {
		t.Fatalf("expected 1-level Claude bundle (%s, desktop_bundle), got (%q, %q)", oneLevel, gotBin, gotSrc)
	}

	// 2-level layout: claude-code/<version>/<hash>/claude.app/Contents/MacOS/claude.
	tmp2 := t.TempDir()
	appSupport2 := filepath.Join(tmp2, "ClaudeAppSupport")
	twoLevel := filepath.Join(appSupport2, "claude-code", "2.1.335", "b86f1352acdc", "claude.app", "Contents", "MacOS", "claude")
	writeFakeExec(t, twoLevel)
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", appSupport2)

	gotBin, gotSrc = ResolveClaudeBinaryDetail()
	if gotBin != twoLevel || gotSrc != "desktop_bundle" {
		t.Fatalf("expected 2-level Claude bundle (%s, desktop_bundle), got (%q, %q)", twoLevel, gotBin, gotSrc)
	}
}
