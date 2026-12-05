package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

var (
	mockSleepRe = regexp.MustCompile(`\[sleep:([^\]]+)\]`)
	mockWriteRe = regexp.MustCompile(`\[write:([^:\]]+):([^\]]*)\]`)
)

// MockBackend is a deterministic runtime driver for offline CI and conformance tests.
type MockBackend struct{}

func (MockBackend) Name() string { return "mock" }

func (MockBackend) SupportsInTurnSteer() bool { return true }

func (MockBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, steerCh <-chan string) (*TurnResult, error) {
	var steered []string

	// Process [write:<relpath>:<content>] directives inside session.Cwd.
	cwd := "."
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cwd = session.Cwd
	}
	for _, match := range mockWriteRe.FindAllStringSubmatch(prompt, -1) {
		relPath := strings.TrimSpace(match[1])
		content := match[2]
		if relPath == "" {
			continue
		}
		target := filepath.Join(cwd, filepath.Clean(relPath))
		absCwd, err1 := filepath.Abs(cwd)
		absTarget, err2 := filepath.Abs(target)
		if err1 == nil && err2 == nil {
			relCheck, relErr := filepath.Rel(absCwd, absTarget)
			if relErr != nil || strings.HasPrefix(relCheck, "..") {
				return nil, fmt.Errorf("mock write path escapes cwd: %q", relPath)
			}
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return nil, fmt.Errorf("mock write mkdir: %w", err)
		}
		if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
			return nil, fmt.Errorf("mock write file: %w", err)
		}
	}

	// Process [sleep:<dur>] directives while listening on steerCh and ctx.Done().
	for _, match := range mockSleepRe.FindAllStringSubmatch(prompt, -1) {
		dur, err := time.ParseDuration(strings.TrimSpace(match[1]))
		if err != nil || dur <= 0 {
			continue
		}
		timer := time.NewTimer(dur)
		waiting := true
		for waiting {
			select {
			case <-timer.C:
				waiting = false
			case msg, ok := <-steerCh:
				if !ok {
					steerCh = nil
					continue
				}
				steered = append(steered, msg)
			case <-ctx.Done():
				timer.Stop()
				out := formatMockOutput(prompt, steered)
				return &TurnResult{Status: "interrupted", Output: out}, ctx.Err()
			}
		}
	}

	// Drain any pending steer messages already buffered.
	for steerCh != nil {
		select {
		case msg, ok := <-steerCh:
			if !ok {
				steerCh = nil
			} else {
				steered = append(steered, msg)
			}
		default:
			steerCh = nil
		}
	}

	// Check for explicit [json:<rawjson>] payload.
	if rawJSON, ok := extractMockJSONDirective(prompt); ok {
		var parsed any
		if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
			return nil, fmt.Errorf("mock [json:...] invalid JSON: %w", err)
		}
		canonical, _ := json.Marshal(parsed)
		return &TurnResult{
			Status:           "completed",
			Output:           string(canonical),
			StructuredOutput: parsed,
		}, nil
	}

	// Synthesize schema-conforming JSON when outputSchema is provided.
	if outputSchema != nil {
		val := synthesizeFromSchema(outputSchema, steered)
		b, err := json.Marshal(val)
		if err != nil {
			return nil, fmt.Errorf("mock marshal structured output: %w", err)
		}
		return &TurnResult{
			Status:           "completed",
			Output:           string(b),
			StructuredOutput: val,
		}, nil
	}

	return &TurnResult{
		Status: "completed",
		Output: formatMockOutput(prompt, steered),
	}, nil
}

func formatMockOutput(prompt string, steered []string) string {
	var b strings.Builder
	b.WriteString("mock:")
	b.WriteString(strings.TrimSpace(prompt))
	for _, s := range steered {
		b.WriteString(" [steered:")
		b.WriteString(s)
		b.WriteString("]")
	}
	return b.String()
}

// extractMockJSONDirective extracts the JSON payload from [json:<rawjson>],
// balancing braces/brackets so nested JSON arrays/objects work cleanly.
func extractMockJSONDirective(prompt string) (string, bool) {
	const prefix = "[json:"
	start := strings.Index(prompt, prefix)
	if start < 0 {
		return "", false
	}
	rest := prompt[start+len(prefix):]
	depth := 0
	inString := false
	escaped := false
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}':
			if depth > 0 {
				depth--
			}
		case ']':
			if depth == 0 {
				return strings.TrimSpace(rest[:i]), true
			}
			depth--
		}
	}
	return "", false
}

func synthesizeFromSchema(schema map[string]any, steered []string) any {
	typ, _ := schema["type"].(string)
	switch typ {
	case "string":
		if len(steered) > 0 {
			return "ok " + strings.Join(steered, "; ")
		}
		return "ok"
	case "integer", "number":
		return 0
	case "boolean":
		return true
	case "array":
		return []any{}
	case "object", "":
		obj := map[string]any{}
		props, _ := schema["properties"].(map[string]any)
		for _, reqKey := range toStringSlice(schema["required"]) {
			if propSchema, ok := props[reqKey].(map[string]any); ok {
				obj[reqKey] = synthesizeFromSchema(propSchema, steered)
			} else {
				obj[reqKey] = "ok"
			}
		}
		for k, rawProp := range props {
			if _, exists := obj[k]; exists {
				continue
			}
			if propSchema, ok := rawProp.(map[string]any); ok {
				obj[k] = synthesizeFromSchema(propSchema, steered)
			}
		}
		return obj
	default:
		return "ok"
	}
}

func toStringSlice(v any) []string {
	switch xs := v.(type) {
	case []string:
		return xs
	case []any:
		out := make([]string, 0, len(xs))
		for _, item := range xs {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
