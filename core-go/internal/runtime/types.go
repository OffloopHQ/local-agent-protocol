package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/validate"
)

const errInvalidParams = -32602

// NormalizeSteerStrategy validates and canonicalizes a steering strategy.
// Accepts "", "inject", "in_turn" (alias -> "inject"), "queue_next", "interrupt_and_replace".
func NormalizeSteerStrategy(raw string) (string, error) {
	v, err := validate.ValidateSteerStrategy(raw)
	if err != nil {
		return "", &rpc.Error{Code: errInvalidParams, Message: err.Error()}
	}
	return v, nil
}

// NormalizeOnConflict validates an adoption conflict policy ("", "fork", "queue", "error").
func NormalizeOnConflict(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	v, err := validate.ValidateConflictPolicy(raw)
	if err != nil {
		return "", &rpc.Error{Code: errInvalidParams, Message: err.Error()}
	}
	return v, nil
}

// NormalizeMessageDelivery validates and canonicalizes message delivery mode.
// Accepts "", "auto", "push", "queue", and alias "mailbox" (-> "queue").
func NormalizeMessageDelivery(raw string) (string, error) {
	v, err := validate.ValidateDeliveryPolicy(raw)
	if err != nil {
		return "", &rpc.Error{Code: errInvalidParams, Message: err.Error()}
	}
	return v, nil
}

type SpawnRequest struct {
	Driver       string         `json:"driver"`
	Surface      string         `json:"surface,omitempty"`
	Role         string         `json:"role,omitempty"`
	Path         string         `json:"path,omitempty"`
	Cwd          string         `json:"cwd,omitempty"`
	Model        string         `json:"model,omitempty"`
	Prompt       string         `json:"prompt,omitempty"`
	OutputSchema map[string]any `json:"outputSchema,omitempty"`
	MaxDepth     int            `json:"maxDepth,omitempty"`
	CallStack    []string       `json:"callStack,omitempty"`
	EmitOSC7501  bool           `json:"emitOsc7501,omitempty"`
}

type SpawnResult struct {
	SessionURI       string `json:"sessionUri"`
	Path             string `json:"path,omitempty"`
	Driver           string `json:"driver"`
	Ownership        string `json:"ownership"`
	WorkspaceDir     string `json:"workspaceDir,omitempty"`
	SocketPath       string `json:"socketPath,omitempty"`
	TurnID           string `json:"turnId,omitempty"`
	Output           string `json:"output,omitempty"`
	StructuredOutput any    `json:"structuredOutput,omitempty"`
}

type TurnRequest struct {
	SessionURI   string         `json:"sessionUri"`
	Prompt       string         `json:"prompt"`
	OutputSchema map[string]any `json:"outputSchema,omitempty"`
	Timeout      time.Duration  `json:"timeout,omitempty"`
}

type TurnResult struct {
	TurnID           string `json:"turnId,omitempty"`
	Status           string `json:"status"`
	Output           string `json:"output"`
	StructuredOutput any    `json:"structuredOutput,omitempty"`
}

type SteerRequest struct {
	SessionURI     string `json:"sessionUri"`
	ExpectedTurnID string `json:"expectedTurnId,omitempty"`
	Message        string `json:"message"`
	Strategy       string `json:"strategy,omitempty"`
}

type SteerReceipt struct {
	TurnID            string `json:"turnId,omitempty"`
	DeliveryStatus    string `json:"deliveryStatus"`
	EffectiveStrategy string `json:"effectiveStrategy,omitempty"`
	MessageID         string `json:"messageId,omitempty"`
}

type AdoptRequest struct {
	SessionURI string `json:"sessionUri"`
	OnConflict string `json:"onConflict,omitempty"`
	Prompt     string `json:"prompt,omitempty"`
	Desktop    bool   `json:"desktop,omitempty"`
	Background bool   `json:"background,omitempty"`
}

type AdoptResult struct {
	SessionURI string `json:"sessionUri"`
	Mode       string `json:"mode"`
	Output     string `json:"output,omitempty"`
}

type RouteMessageRequest struct {
	MessageID      string `json:"messageId,omitempty"`
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
	FromURI        string `json:"fromUri"`
	ToURI          string `json:"toUri"`
	Channel        string `json:"channel,omitempty"`
	Body           string `json:"body"`
	Delivery       string `json:"delivery,omitempty"`
}

type RouteMessageResult struct {
	SteeredTurnID   string `json:"steeredTurnId,omitempty"`
	CodexQueued     bool   `json:"codexQueued,omitempty"`
	MessageID       string `json:"messageId"`
	DeliveryActual  string `json:"deliveryActual"`
	WakeupTriggered bool   `json:"wakeupTriggered"`
	RecipientRead   bool   `json:"recipientRead"`
	Deduplicated    bool   `json:"deduplicated,omitempty"`
	DeliveryWarning string `json:"deliveryWarning,omitempty"`
	RecoveryHint    string `json:"recoveryHint,omitempty"`
}

type PeerStatusInfo struct {
	SessionURI           string `json:"sessionUri"`
	Status               string `json:"status"`
	ActiveTurnID         string `json:"activeTurnId,omitempty"`
	LastTurnID           string `json:"lastTurnId,omitempty"`
	LastTurnStatus       string `json:"lastTurnStatus,omitempty"`
	TurnSeq              int64  `json:"turnSeq"`
	QueuedTurnCount      int    `json:"queuedTurnCount"`
	LastOutput           string `json:"lastOutput,omitempty"`
	NativeSessionURI     string `json:"nativeSessionUri,omitempty"`
	NativeConversationID string `json:"nativeConversationId,omitempty"`
	TranscriptPath       string `json:"transcriptPath,omitempty"`
	StateVersion         uint64 `json:"stateVersion,omitempty"`
}

// NativeSessionBinding records the underlying native runtime conversation/transcript
// discovered for a managed PeerHost session (e.g. an Antigravity CLI conversation).
type NativeSessionBinding struct {
	NativeID       string
	NativeURI      string
	Surface        string
	TranscriptPath string
}

type nativeSessionBinderKey struct{}

// WithNativeSessionBinder attaches a callback to ctx so a DriverBackend can
// asynchronously report a mid-turn native session/transcript binding to PeerHost.
func WithNativeSessionBinder(ctx context.Context, fn func(NativeSessionBinding)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, nativeSessionBinderKey{}, fn)
}

// NotifyNativeSessionBinding invokes any native session binder attached to ctx.
func NotifyNativeSessionBinding(ctx context.Context, b NativeSessionBinding) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(nativeSessionBinderKey{}).(func(NativeSessionBinding)); ok && fn != nil {
		fn(b)
	}
}

type CodexQueueReceipt struct {
	Queued    bool   `json:"queued"`
	Resumed   bool   `json:"resumed"`
	Warning   string `json:"warning,omitempty"`
	RawOutput string `json:"rawOutput,omitempty"`
}

// DriverBackend is implemented by pluggable local agent runtime drivers.
type DriverBackend interface {
	Name() string
	RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, steerCh <-chan string) (*TurnResult, error)
}

// InTurnSteerable may be implemented by DriverBackends that consume steerCh mid-turn.
type InTurnSteerable interface {
	SupportsInTurnSteer() bool
}

func supportsInTurnSteer(b DriverBackend) bool {
	if s, ok := b.(InTurnSteerable); ok {
		return s.SupportsInTurnSteer()
	}
	return false
}

// ParseSessionURI extracts the driver and local session ID from a lap://<driver>/<id> URI.
func ParseSessionURI(uri string) (driverName, sessionID string) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(uri), "lap://")
	driverName, sessionID, ok := strings.Cut(trimmed, "/")
	if !ok {
		return "", trimmed
	}
	return driverName, sessionID
}

func newID(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}
