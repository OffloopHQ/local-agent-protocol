package validate

import (
	"strings"
	"testing"
)

func TestValidateOutputFormat(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"", "markdown", false},
		{"  ", "markdown", false},
		{"markdown", "markdown", false},
		{"MARKDOWN", "markdown", false},
		{"json", "json", false},
		{" JSON ", "json", false},
		{"yaml", "", true},
		{"xml", "", true},
	}
	for _, tc := range cases {
		got, err := ValidateOutputFormat(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ValidateOutputFormat(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
		}
		if got != tc.want {
			t.Errorf("ValidateOutputFormat(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestValidateDriverSlug(t *testing.T) {
	valid := []string{"codex", "claude-code", "claude-cowork", "opencode", "antigravity", "gemini-cli", "grok-bot", "deepseek-harness", "acp-generic", "mock", "a", "my_driver.v1", strings.Repeat("a", 64)}
	for _, v := range valid {
		got, err := ValidateDriverSlug(v)
		if err != nil || got != v {
			t.Errorf("ValidateDriverSlug(%q) = (%q, %v), want (%q, nil)", v, got, err, v)
		}
	}
	invalid := []string{"", "   ", "Codex", "-codex", ".codex", "_codex", "codex/1", "codex 1", strings.Repeat("a", 65), "bad!slug"}
	for _, v := range invalid {
		if _, err := ValidateDriverSlug(v); err == nil {
			t.Errorf("ValidateDriverSlug(%q) expected error, got nil", v)
		}
	}
}

func TestValidateSessionURI(t *testing.T) {
	valid := []string{
		"lap://codex/thr_123",
		"lap://claude-code/ses_demo:1.2-3",
		"lap://a/1",
	}
	for _, v := range valid {
		got, err := ValidateSessionURI(v)
		if err != nil || got != v {
			t.Errorf("ValidateSessionURI(%q) = (%q, %v), want (%q, nil)", v, got, err, v)
		}
	}
	invalid := []string{
		"",
		"codex/thr_123",
		"http://codex/thr_123",
		"lap://Codex/thr_123",
		"lap://codex/",
		"lap:///thr_123",
		"lap://codex/a/b",
		"lap://codex/bad id",
		"lap://codex/" + strings.Repeat("x", 257),
	}
	for _, v := range invalid {
		if _, err := ValidateSessionURI(v); err == nil {
			t.Errorf("ValidateSessionURI(%q) expected error, got nil", v)
		}
	}
}

func TestValidateSessionSelector(t *testing.T) {
	valid := []string{
		"lap://codex/thr_demo_codex",
		"thr_demo_codex",
		"demo",
		"s1", // short exact SessionId allowed at syntactic validation layer
		"abc:123.def-456",
	}
	for _, v := range valid {
		got, err := ValidateSessionSelector(v)
		if err != nil || got != v {
			t.Errorf("ValidateSessionSelector(%q) = (%q, %v), want (%q, nil)", v, got, err, v)
		}
	}
	invalid := []string{
		"",
		"   ",
		"lap://BAD/id",
		"lap://codex/",
		"has space",
		"slash/not/allowed",
		strings.Repeat("x", 257),
	}
	for _, v := range invalid {
		if _, err := ValidateSessionSelector(v); err == nil {
			t.Errorf("ValidateSessionSelector(%q) expected error, got nil", v)
		}
	}
}

func TestValidateLogicalPath(t *testing.T) {
	valid := []string{
		"reviewer",
		"/root",
		"/root/codex-reviewer",
		"/a/b.c/d_e-1",
		strings.Repeat("a", 256),
	}
	for _, v := range valid {
		got, err := ValidateLogicalPath(v)
		if err != nil || got != v {
			t.Errorf("ValidateLogicalPath(%q) = (%q, %v), want (%q, nil)", v, got, err, v)
		}
	}
	invalid := []string{
		"",
		"/",
		"//root",
		"/root/",
		"root/child", // missing leading slash for multi-segment path
		"/root/has space",
		strings.Repeat("a", 257),
	}
	for _, v := range invalid {
		if _, err := ValidateLogicalPath(v); err == nil {
			t.Errorf("ValidateLogicalPath(%q) expected error, got nil", v)
		}
	}
}

func TestValidateReadView(t *testing.T) {
	if got, err := ValidateReadView(""); err != nil || got != "summary" {
		t.Fatalf("empty view = (%q, %v), want (summary, nil)", got, err)
	}
	for _, v := range ReadViews {
		if got, err := ValidateReadView(strings.ToUpper(v)); err != nil || got != v {
			t.Errorf("ValidateReadView(%q) = (%q, %v), want (%q, nil)", v, got, err, v)
		}
	}
	if _, err := ValidateReadView("full"); err == nil {
		t.Errorf("ValidateReadView(full) expected error")
	}
}

func TestValidateTurnsExpr(t *testing.T) {
	cases := []struct {
		in        string
		wantStart int
		wantEnd   int
		wantErr   bool
	}{
		{"", 0, 0, false},
		{"1", 1, 1, false},
		{"15", 15, 15, false},
		{"10:25", 10, 25, false},
		{"5:5", 5, 5, false},
		{" 3:9 ", 3, 9, false},
		{"25:10", 0, 0, true},
		{"0", 0, 0, true},
		{"0:5", 0, 0, true},
		{"5:0", 0, 0, true},
		{"-1:5", 0, 0, true},
		{"1:2:3", 0, 0, true},
		{"abc", 0, 0, true},
		{"10:", 0, 0, true},
		{":10", 0, 0, true},
	}
	for _, tc := range cases {
		s, e, err := ValidateTurnsExpr(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ValidateTurnsExpr(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
			continue
		}
		if s != tc.wantStart || e != tc.wantEnd {
			t.Errorf("ValidateTurnsExpr(%q) = (%d, %d), want (%d, %d)", tc.in, s, e, tc.wantStart, tc.wantEnd)
		}
	}
}

func TestValidateCursorAndOffset(t *testing.T) {
	cases := []struct {
		offset  int
		cursor  string
		want    int
		wantErr bool
	}{
		{0, "", 0, false},
		{10, "", 10, false},
		{0, "25", 25, false},
		{10, "40", 40, false},
		{0, "0", 0, false},
		{-1, "", 0, true},
		{-1, "10", 0, true},
		{0, "abc", 0, true},
		{0, "-5", 0, true},
		{0, "1.5", 0, true},
		{0, "99999999999999999999999999", 0, true},
	}
	for _, tc := range cases {
		got, err := ValidateCursorAndOffset(tc.offset, tc.cursor)
		if (err != nil) != tc.wantErr {
			t.Errorf("ValidateCursorAndOffset(%d, %q) err=%v wantErr=%v", tc.offset, tc.cursor, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("ValidateCursorAndOffset(%d, %q) = %d, want %d", tc.offset, tc.cursor, got, tc.want)
		}
	}
}

func TestValidateBoundedIntAndNonNegative(t *testing.T) {
	if got, err := ValidateBoundedInt("limit", 0, 25, 100); err != nil || got != 25 {
		t.Errorf("default case: got (%d, %v), want (25, nil)", got, err)
	}
	if got, err := ValidateBoundedInt("limit", 50, 25, 100); err != nil || got != 50 {
		t.Errorf("in-range case: got (%d, %v), want (50, nil)", got, err)
	}
	if got, err := ValidateBoundedInt("limit", 500, 25, 100); err != nil || got != 100 {
		t.Errorf("clamped case: got (%d, %v), want (100, nil)", got, err)
	}
	if _, err := ValidateBoundedInt("limit", -1, 25, 100); err == nil {
		t.Errorf("negative case: expected error")
	}

	if got, err := ValidateNonNegativeInt("offset", 0); err != nil || got != 0 {
		t.Errorf("ValidateNonNegativeInt(0) = (%d, %v)", got, err)
	}
	if got, err := ValidateNonNegativeInt("offset", 42); err != nil || got != 42 {
		t.Errorf("ValidateNonNegativeInt(42) = (%d, %v)", got, err)
	}
	if _, err := ValidateNonNegativeInt("offset", -3); err == nil {
		t.Errorf("ValidateNonNegativeInt(-3) expected error")
	}
}

func TestValidateAliasesAndEnums(t *testing.T) {
	// SendMode
	if got, err := ValidateSendMode(""); err != nil || got != "message" {
		t.Errorf("ValidateSendMode('') = (%q, %v)", got, err)
	}
	for _, m := range SendModes {
		if got, err := ValidateSendMode(m); err != nil || got != m {
			t.Errorf("ValidateSendMode(%q) = (%q, %v)", m, got, err)
		}
	}
	if _, err := ValidateSendMode("broadcast"); err == nil {
		t.Errorf("ValidateSendMode(broadcast) expected error")
	}

	// DeliveryPolicy + alias "mailbox" -> "queue"
	if got, err := ValidateDeliveryPolicy(""); err != nil || got != "auto" {
		t.Errorf("ValidateDeliveryPolicy('') = (%q, %v)", got, err)
	}
	if got, err := ValidateDeliveryPolicy("mailbox"); err != nil || got != "queue" {
		t.Errorf("ValidateDeliveryPolicy(mailbox) = (%q, %v), want (queue, nil)", got, err)
	}
	if got, err := ValidateDeliveryPolicy("MAILBOX"); err != nil || got != "queue" {
		t.Errorf("ValidateDeliveryPolicy(MAILBOX) = (%q, %v), want (queue, nil)", got, err)
	}
	if _, err := ValidateDeliveryPolicy("carrier_pigeon"); err == nil {
		t.Errorf("ValidateDeliveryPolicy(carrier_pigeon) expected error")
	}

	// SteerStrategy + alias "in_turn" -> "inject"
	if got, err := ValidateSteerStrategy(""); err != nil || got != "inject" {
		t.Errorf("ValidateSteerStrategy('') = (%q, %v)", got, err)
	}
	if got, err := ValidateSteerStrategy("in_turn"); err != nil || got != "inject" {
		t.Errorf("ValidateSteerStrategy(in_turn) = (%q, %v), want (inject, nil)", got, err)
	}
	if got, err := ValidateSteerStrategy("interrupt_and_replace"); err != nil || got != "interrupt_and_replace" {
		t.Errorf("ValidateSteerStrategy(interrupt_and_replace) = (%q, %v)", got, err)
	}
	if _, err := ValidateSteerStrategy("force"); err == nil {
		t.Errorf("ValidateSteerStrategy(force) expected error")
	}

	// WorkspaceMode + alias "worktree" -> "git_worktree" + conflict detection
	wsCases := []struct {
		ws      string
		wt      bool
		want    string
		wantErr bool
	}{
		{"", false, "shared", false},
		{"", true, "git_worktree", false},
		{"shared", false, "shared", false},
		{"readonly", false, "readonly", false},
		{"git_worktree", false, "git_worktree", false},
		{"git_worktree", true, "git_worktree", false},
		{"worktree", false, "git_worktree", false},
		{"worktree", true, "git_worktree", false},
		{"readonly", true, "", true},
		{"shared", true, "", true},
		{"invalid_mode", false, "", true},
	}
	for _, tc := range wsCases {
		got, err := ValidateWorkspaceMode(tc.ws, tc.wt)
		if (err != nil) != tc.wantErr {
			t.Errorf("ValidateWorkspaceMode(%q, %v) err=%v wantErr=%v", tc.ws, tc.wt, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("ValidateWorkspaceMode(%q, %v) = %q, want %q", tc.ws, tc.wt, got, tc.want)
		}
	}

	// CleanupPolicy
	if got, err := ValidateCleanupPolicy(""); err != nil || got != "auto" {
		t.Errorf("ValidateCleanupPolicy('') = (%q, %v)", got, err)
	}
	if _, err := ValidateCleanupPolicy("never"); err == nil {
		t.Errorf("ValidateCleanupPolicy(never) expected error")
	}

	// ConflictPolicy
	if got, err := ValidateConflictPolicy(""); err != nil || got != "fork" {
		t.Errorf("ValidateConflictPolicy('') = (%q, %v)", got, err)
	}
	if _, err := ValidateConflictPolicy("overwrite"); err == nil {
		t.Errorf("ValidateConflictPolicy(overwrite) expected error")
	}

	// TaskAction (required)
	if _, err := ValidateTaskAction(""); err == nil {
		t.Errorf("ValidateTaskAction('') expected error")
	}
	for _, a := range TaskActions {
		if got, err := ValidateTaskAction(a); err != nil || got != a {
			t.Errorf("ValidateTaskAction(%q) = (%q, %v)", a, got, err)
		}
	}
	if _, err := ValidateTaskAction("delete"); err == nil {
		t.Errorf("ValidateTaskAction(delete) expected error")
	}

	// TaskStatus (required)
	if _, err := ValidateTaskStatus(""); err == nil {
		t.Errorf("ValidateTaskStatus('') expected error")
	}
	for _, s := range TaskStatuses {
		if got, err := ValidateTaskStatus(s); err != nil || got != s {
			t.Errorf("ValidateTaskStatus(%q) = (%q, %v)", s, got, err)
		}
	}
	if _, err := ValidateTaskStatus("archived"); err == nil {
		t.Errorf("ValidateTaskStatus(archived) expected error")
	}

	// WaitMode
	if got, err := ValidateWaitMode(""); err != nil || got != "all" {
		t.Errorf("ValidateWaitMode('') = (%q, %v)", got, err)
	}
	if got, err := ValidateWaitMode("any"); err != nil || got != "any" {
		t.Errorf("ValidateWaitMode(any) = (%q, %v)", got, err)
	}
	if _, err := ValidateWaitMode("first"); err == nil {
		t.Errorf("ValidateWaitMode(first) expected error")
	}

	// FailurePolicy
	if got, err := ValidateFailurePolicy(""); err != nil || got != "partial_ok" {
		t.Errorf("ValidateFailurePolicy('') = (%q, %v)", got, err)
	}
	if got, err := ValidateFailurePolicy("fail_fast"); err != nil || got != "fail_fast" {
		t.Errorf("ValidateFailurePolicy(fail_fast) = (%q, %v)", got, err)
	}
	if _, err := ValidateFailurePolicy("ignore"); err == nil {
		t.Errorf("ValidateFailurePolicy(ignore) expected error")
	}

	// TurnScope
	if got, err := ValidateTurnScope(""); err != nil || got != "auto" {
		t.Errorf("ValidateTurnScope('') = (%q, %v)", got, err)
	}
	for _, s := range TurnScopes {
		if got, err := ValidateTurnScope(strings.ToUpper(s)); err != nil || got != s {
			t.Errorf("ValidateTurnScope(%q) = (%q, %v)", s, got, err)
		}
	}
	if _, err := ValidateTurnScope("previous"); err == nil {
		t.Errorf("ValidateTurnScope(previous) expected error")
	}

	// WaitUntil
	if got, err := ValidateWaitUntil(""); err != nil || got != "quiescent" {
		t.Errorf("ValidateWaitUntil('') = (%q, %v)", got, err)
	}
	for _, u := range WaitUntils {
		if got, err := ValidateWaitUntil(strings.ToUpper(u)); err != nil || got != u {
			t.Errorf("ValidateWaitUntil(%q) = (%q, %v)", u, got, err)
		}
	}
	if _, err := ValidateWaitUntil("idle"); err == nil {
		t.Errorf("ValidateWaitUntil(idle) expected error")
	}

	// WaitAction
	if got, err := ValidateWaitAction(""); err != nil || got != "wait" {
		t.Errorf("ValidateWaitAction('') = (%q, %v)", got, err)
	}
	for _, a := range WaitActions {
		if got, err := ValidateWaitAction(strings.ToUpper(a)); err != nil || got != a {
			t.Errorf("ValidateWaitAction(%q) = (%q, %v)", a, got, err)
		}
	}
	if _, err := ValidateWaitAction("subscribe"); err == nil {
		t.Errorf("ValidateWaitAction(subscribe) expected error")
	}

	// ObservationMode
	if got, err := ValidateObservationMode(""); err != nil || got != "polled_degraded" {
		t.Errorf("ValidateObservationMode('') = (%q, %v)", got, err)
	}
	for _, m := range ObservationModes {
		if got, err := ValidateObservationMode(strings.ToUpper(m)); err != nil || got != m {
			t.Errorf("ValidateObservationMode(%q) = (%q, %v)", m, got, err)
		}
	}
	if _, err := ValidateObservationMode("websocket"); err == nil {
		t.Errorf("ValidateObservationMode(websocket) expected error")
	}
}
