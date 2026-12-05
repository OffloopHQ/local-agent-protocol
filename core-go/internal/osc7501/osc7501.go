package osc7501

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	prefix = "\x1b]7501;"
	st     = "\x1b\\"
)

// Status represents a Program Status Protocol (OSC 7501) record.
type Status struct {
	State    string `json:"state"`
	Kind     string `json:"kind,omitempty"`
	App      string `json:"app,omitempty"`
	ID       string `json:"id,omitempty"`
	Progress *int   `json:"progress,omitempty"`
	Title    string `json:"title,omitempty"`
	Message  string `json:"msg,omitempty"`
}

// Encode serializes a Status into an OSC 7501 escape sequence with Base64-encoded title/msg.
func Encode(s Status) string {
	var parts []string
	if s.State != "" {
		parts = append(parts, "state="+s.State)
	}
	if s.Kind != "" {
		parts = append(parts, "kind="+s.Kind)
	}
	if s.App != "" {
		parts = append(parts, "app="+s.App)
	}
	if s.ID != "" {
		parts = append(parts, "id="+s.ID)
	}
	if s.Progress != nil {
		parts = append(parts, fmt.Sprintf("progress=%d", *s.Progress))
	}
	if s.Title != "" {
		parts = append(parts, "title="+base64.StdEncoding.EncodeToString([]byte(s.Title)))
	}
	if s.Message != "" {
		parts = append(parts, "msg="+base64.StdEncoding.EncodeToString([]byte(s.Message)))
	}
	return prefix + strings.Join(parts, ":") + st
}

// Parse decodes a single OSC 7501 escape sequence (terminated by ESC \ or BEL).
func Parse(seq string) (Status, error) {
	if !strings.HasPrefix(seq, prefix) {
		return Status{}, errors.New("missing OSC 7501 prefix")
	}
	body := strings.TrimPrefix(seq, prefix)
	switch {
	case strings.HasSuffix(body, st):
		body = strings.TrimSuffix(body, st)
	case strings.HasSuffix(body, "\x07"):
		body = strings.TrimSuffix(body, "\x07")
	default:
		return Status{}, errors.New("missing OSC string terminator")
	}

	var out Status
	for _, token := range strings.Split(body, ":") {
		if token == "" {
			continue
		}
		k, v, ok := strings.Cut(token, "=")
		if !ok {
			return Status{}, fmt.Errorf("invalid key=value token %q", token)
		}
		switch k {
		case "state":
			out.State = v
		case "kind":
			out.Kind = v
		case "app":
			out.App = v
		case "id":
			out.ID = v
		case "progress":
			n, err := strconv.Atoi(v)
			if err != nil {
				return Status{}, fmt.Errorf("invalid progress %q: %w", v, err)
			}
			out.Progress = &n
		case "title":
			b, err := base64.StdEncoding.DecodeString(v)
			if err != nil {
				return Status{}, fmt.Errorf("decode title: %w", err)
			}
			out.Title = string(b)
		case "msg":
			b, err := base64.StdEncoding.DecodeString(v)
			if err != nil {
				return Status{}, fmt.Errorf("decode msg: %w", err)
			}
			out.Message = string(b)
		}
	}
	if out.State == "" {
		return Status{}, errors.New("OSC 7501 requires mandatory state field")
	}
	return out, nil
}

// ExtractAll scans a terminal byte stream and returns all valid OSC 7501 records in order.
func ExtractAll(stream string) []Status {
	var results []Status
	idx := 0
	for idx < len(stream) {
		start := strings.Index(stream[idx:], prefix)
		if start < 0 {
			break
		}
		absStart := idx + start
		rest := stream[absStart+len(prefix):]
		endST := strings.Index(rest, st)
		endBEL := strings.IndexByte(rest, '\x07')
		endRel := -1
		termLen := 0
		if endST >= 0 && (endBEL < 0 || endST < endBEL) {
			endRel = endST
			termLen = len(st)
		} else if endBEL >= 0 {
			endRel = endBEL
			termLen = 1
		}
		if endRel < 0 {
			break
		}
		seq := stream[absStart : absStart+len(prefix)+endRel+termLen]
		if parsed, err := Parse(seq); err == nil {
			results = append(results, parsed)
		}
		idx = absStart + len(prefix) + endRel + termLen
	}
	return results
}

// HasOSC133Prompt returns true if a shell prompt mark (OSC 133;A) appears in stream,
// signaling automatic cleanup of transient working/blocked states.
func HasOSC133Prompt(stream string) bool {
	return strings.Contains(stream, "\x1b]133;A")
}
