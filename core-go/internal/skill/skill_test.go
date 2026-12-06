package skill

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestRepoSkillStubMatchesStubMarkdownByteForByte(t *testing.T) {
	repoSkillPath := filepath.Join("..", "..", "..", "skills", "agents", "SKILL.md")
	data, err := os.ReadFile(repoSkillPath)
	if err != nil {
		t.Fatalf("read %s: %v", repoSkillPath, err)
	}
	want := StubMarkdown()
	got := string(data)
	if got != want {
		t.Fatalf("skills/agents/SKILL.md drifted from skill.StubMarkdown() (got %d bytes, want %d bytes)", len(got), len(want))
	}
}

func TestSkillStubAndFullGuideContracts(t *testing.T) {
	stub := StubMarkdown()
	full := FullGuide("0.1.0-test")

	if !strings.Contains(stub, `lap-stub: "4"`) {
		t.Errorf("StubMarkdown() missing metadata lap-stub: \"4\"")
	}

	coreTools := []string{
		"agents_list",
		"sessions_search",
		"session_read",
		"agent_wait",
		"agent_spawn",
		"agent_send",
		"agent_stop",
	}
	for _, tool := range coreTools {
		if !strings.Contains(stub, tool) {
			t.Errorf("StubMarkdown() missing core tool %q", tool)
		}
		if !strings.Contains(full, tool) {
			t.Errorf("FullGuide() missing core tool %q", tool)
		}
	}

	requiredStubTokens := []string{
		"notifyOnComplete",
		"continuous",
		"includeProgress",
		"progressIntervalMs",
		"stallTimeoutMs",
		"ack",
		"cancel",
		"turn_progress",
		"peer_reply",
		"stall_detected",
		"session_blocked",
		"turn_quiescent",
	}
	for _, tok := range requiredStubTokens {
		if !strings.Contains(stub, tok) {
			t.Errorf("StubMarkdown() missing required proactive follow-up token %q", tok)
		}
	}

	legacyTools := []string{
		"session_handoff",
		"session_adopt",
		"agent_steer",
		"agent_interrupt",
		"inbox_read",
		"task_board",
		"workflow_run",
		"lap_api_describe",
	}
	for name, doc := range map[string]string{"StubMarkdown": stub, "FullGuide": full} {
		for lineno, line := range strings.Split(doc, "\n") {
			if strings.Contains(line, "--all-tools") || strings.Contains(line, "LAP_MCP_ALL_TOOLS") {
				continue
			}
			for _, legacy := range legacyTools {
				re := regexp.MustCompile(`\b` + regexp.QuoteMeta(legacy) + `\b`)
				if re.MatchString(line) {
					t.Errorf("%s line %d contains retired legacy tool %q outside --all-tools note: %s", name, lineno+1, legacy, line)
				}
			}
		}
	}
}
