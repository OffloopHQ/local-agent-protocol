package indexer

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const defaultHandoffTokenBudget = 4000

// HandoffPacket is a token-budgeted structured handoff payload for transferring
// session context from one agent harness to another.
type HandoffPacket struct {
	SourceURI      string           `json:"sourceUri"`
	TargetDriver   string           `json:"targetDriver"`
	Cwd            string           `json:"cwd,omitempty"`
	GitBranch      string           `json:"gitBranch,omitempty"`
	TouchedFiles   []string         `json:"touchedFiles,omitempty"`
	Summary        string           `json:"summary"`
	RecentEvents   []map[string]any `json:"recentEvents,omitempty"`
	DiffStat       string           `json:"diffStat,omitempty"`
	MarkdownPrompt string           `json:"markdownPrompt"`
}

// BuildHandoff builds a token-budgeted structured handoff packet for sourceURI
// targeting targetDriver (default tokenBudget=4000, ~16000 chars).
func BuildHandoff(ctx context.Context, st *store.Store, sourceURI, targetDriver string, tokenBudget int) (*HandoffPacket, error) {
	if tokenBudget <= 0 {
		tokenBudget = defaultHandoffTokenBudget
	}
	charBudget := tokenBudget * 4

	sess, err := st.GetSession(ctx, sourceURI)
	if err != nil {
		return nil, fmt.Errorf("resolve source session %q: %w", sourceURI, err)
	}

	events, err := st.ListTranscriptEvents(ctx, sess.SessionURI)
	if err != nil {
		return nil, fmt.Errorf("list transcript events: %w", err)
	}
	if len(events) == 0 {
		if diskEvents, derr := LoadTranscriptEventsFromDisk(ctx, st, sess); derr == nil && len(diskEvents) > 0 {
			events = diskEvents
		}
	}

	// Collect touched files, counts, and anchor snippets.
	fileSet := map[string]struct{}{}
	toolCalls := 0
	errCount := 0
	var firstUser, lastAssistant string
	for _, ev := range events {
		if ev.Kind == "tool_call" {
			toolCalls++
		}
		if ev.Kind == "error" {
			errCount++
		}
		if ev.Role == "user" && firstUser == "" && strings.TrimSpace(ev.TextSnippet) != "" {
			firstUser = truncateSnippet(ev.TextSnippet, 400)
		}
		if ev.Role == "assistant" && ev.Kind == "message" && strings.TrimSpace(ev.TextSnippet) != "" {
			lastAssistant = truncateSnippet(ev.TextSnippet, 600)
		}
		if ev.FilesTouched != "" && ev.FilesTouched != "[]" {
			var fs []string
			if json.Unmarshal([]byte(ev.FilesTouched), &fs) == nil {
				for _, f := range fs {
					if f != "" {
						fileSet[f] = struct{}{}
					}
				}
			}
		}
	}

	touchedFiles := make([]string, 0, len(fileSet))
	for f := range fileSet {
		touchedFiles = append(touchedFiles, f)
	}
	sort.Strings(touchedFiles)

	var summaryParts []string
	summaryParts = append(summaryParts, fmt.Sprintf("Session %s (%s): %d events, %d tool calls, %d errors.",
		sess.SessionURI, sess.Driver, len(events), toolCalls, errCount))
	if firstUser != "" {
		summaryParts = append(summaryParts, "Initial request: "+firstUser)
	}
	if lastAssistant != "" {
		summaryParts = append(summaryParts, "Latest assistant update: "+lastAssistant)
	}
	summary := strings.Join(summaryParts, "\n")

	gitBranch := sess.GitBranch
	diffStat := ""
	if sess.Cwd != "" {
		if gitBranch == "" {
			gitBranch = collectGitBranch(ctx, sess.Cwd)
		}
		diffStat = collectGitDiffStat(ctx, sess.Cwd)
		if len(diffStat) > charBudget/4 {
			diffStat = truncateSnippet(diffStat, charBudget/4)
		}
	}

	// Select recent events within ~55% of the character budget, preserving chronological order.
	eventsBudget := (charBudget * 55) / 100
	if eventsBudget < 512 {
		eventsBudget = 512
	}
	var revEvents []map[string]any
	used := 0
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		snippet := strings.TrimSpace(ev.TextSnippet)
		if snippet == "" && ev.ToolName == "" {
			continue
		}
		perEventMax := 1200
		if perEventMax > eventsBudget-used {
			perEventMax = eventsBudget - used
		}
		if perEventMax < 64 {
			break
		}
		snippet = truncateSnippet(snippet, perEventMax)
		item := map[string]any{
			"seq":  ev.Seq,
			"role": ev.Role,
			"kind": ev.Kind,
			"text": snippet,
		}
		if ev.ToolName != "" {
			item["toolName"] = ev.ToolName
		}
		if ev.TurnID != "" {
			item["turnId"] = ev.TurnID
		}
		revEvents = append(revEvents, item)
		used += len(snippet) + 48
		if used >= eventsBudget || len(revEvents) >= 24 {
			break
		}
	}
	// Reverse back into chronological order.
	recentEvents := make([]map[string]any, len(revEvents))
	for i := range revEvents {
		recentEvents[i] = revEvents[len(revEvents)-1-i]
	}

	pkt := &HandoffPacket{
		SourceURI:    sess.SessionURI,
		TargetDriver: targetDriver,
		Cwd:          sess.Cwd,
		GitBranch:    gitBranch,
		TouchedFiles: touchedFiles,
		Summary:      summary,
		RecentEvents: recentEvents,
		DiffStat:     diffStat,
	}
	pkt.MarkdownPrompt = renderHandoffMarkdown(pkt, charBudget)
	return pkt, nil
}

func collectGitBranch(ctx context.Context, cwd string) string {
	fi, err := os.Stat(cwd)
	if err != nil || !fi.IsDir() {
		return ""
	}
	gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(gitCtx, "git", "-C", cwd, "rev-parse", "--abbrev-ref", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func collectGitDiffStat(ctx context.Context, cwd string) string {
	fi, err := os.Stat(cwd)
	if err != nil || !fi.IsDir() {
		return ""
	}
	gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	cmd := exec.CommandContext(gitCtx, "git", "-C", cwd, "diff", "HEAD", "--stat")
	out, err := cmd.Output()
	if err != nil {
		// Fallback for repos without an initial commit.
		out, err = exec.CommandContext(gitCtx, "git", "-C", cwd, "diff", "--stat").Output()
		if err != nil {
			return ""
		}
	}
	return strings.TrimSpace(string(out))
}

func renderHandoffMarkdown(pkt *HandoffPacket, charBudget int) string {
	var b strings.Builder

	target := pkt.TargetDriver
	if target == "" {
		target = "next-agent"
	}
	fmt.Fprintf(&b, "# Session Handoff (%s -> %s)\n\n", pkt.SourceURI, target)
	fmt.Fprintf(&b, "- **Source Session:** `%s`\n", pkt.SourceURI)
	if pkt.Cwd != "" {
		fmt.Fprintf(&b, "- **Working Directory:** `%s`\n", pkt.Cwd)
	}
	if pkt.GitBranch != "" {
		fmt.Fprintf(&b, "- **Git Branch:** `%s`\n", pkt.GitBranch)
	}
	b.WriteString("\n## Summary\n\n")
	b.WriteString(pkt.Summary)
	b.WriteString("\n")

	if len(pkt.TouchedFiles) > 0 {
		b.WriteString("\n## Touched Files\n\n")
		const maxInlineFiles = 20
		shown := pkt.TouchedFiles
		remaining := 0
		if len(shown) > maxInlineFiles {
			remaining = len(shown) - maxInlineFiles
			shown = shown[:maxInlineFiles]
		}
		for _, f := range shown {
			fmt.Fprintf(&b, "- `%s`\n", f)
		}
		if remaining > 0 {
			fmt.Fprintf(&b, "- _...and %d more files_\n", remaining)
		}
	}

	if pkt.DiffStat != "" {
		b.WriteString("\n## Git Diff Stat\n\n```text\n")
		b.WriteString(pkt.DiffStat)
		b.WriteString("\n```\n")
	}

	if len(pkt.RecentEvents) > 0 {
		b.WriteString("\n## Recent Transcript Events\n\n")
		for _, ev := range pkt.RecentEvents {
			role, _ := ev["role"].(string)
			kind, _ := ev["kind"].(string)
			toolName, _ := ev["toolName"].(string)
			text, _ := ev["text"].(string)
			label := fmt.Sprintf("[%s/%s]", role, kind)
			if toolName != "" {
				label = fmt.Sprintf("[%s/%s:%s]", role, kind, toolName)
			}
			line := fmt.Sprintf("- **%s** %s\n", label, strings.ReplaceAll(text, "\n", " "))
			if b.Len()+len(line) > charBudget {
				remaining := charBudget - b.Len() - 16
				if remaining > 32 {
					b.WriteString(truncateSnippet(line, remaining))
					b.WriteString("\n")
				}
				break
			}
			b.WriteString(line)
		}
	}

	out := b.String()
	if charBudget > 0 && len(out) > charBudget {
		out = truncateSnippet(out, charBudget)
	}
	return out
}
