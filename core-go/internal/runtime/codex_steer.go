package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// Only the app-server that loaded the thread may steer it. Never try to
// acquire a different writer's lock via thread/resume during discovery.
func openCodexControl(ctx context.Context, path string) (*codexUnixWSClient, map[string]bool, error) {
	if path == "" {
		return nil, nil, errors.New("Codex control socket unavailable")
	}
	c, err := dialCodexUnixWS(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	ok := false
	defer func() {
		if !ok {
			c.Close()
		}
	}()
	if _, err = c.call(1, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "lap", "version": buildinfo.Version()},
		"capabilities": map[string]bool{"experimentalApi": true},
	}); err != nil {
		return nil, nil, err
	}
	if err = c.notify("initialized", nil); err != nil {
		return nil, nil, err
	}
	loaded := map[string]bool{}
	cursor := ""
	for id := 2; id < 100; id++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := c.call(id, "thread/loaded/list", params)
		if err != nil {
			return nil, nil, err
		}
		var page struct {
			Data       []string
			NextCursor string
		}
		if err = json.Unmarshal(raw, &page); err != nil {
			return nil, nil, err
		}
		for _, tid := range page.Data {
			loaded[tid] = true
		}
		if page.NextCursor == "" {
			ok = true
			return c, loaded, nil
		}
		if cursor == page.NextCursor {
			break
		}
		cursor = page.NextCursor
	}
	return nil, nil, errors.New("invalid Codex loaded thread pagination")
}

// CodexControlThreads is a bounded snapshot for capability reporting only.
func CodexControlThreads(ctx context.Context) map[string]bool {
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	all := map[string]bool{}
	for _, path := range codexControlPaths() {
		if c, loaded, err := openCodexControl(ctx, path); err == nil {
			c.Close()
			for id := range loaded {
				all[id] = true
			}
		}
	}
	return all
}

var errCodexNotLoaded = errors.New("thread is not loaded on the selected Codex app-server")
var errCodexIdle = errors.New("no active Codex turn")

// Once a write has been attempted, a lost reply must never trigger a second
// delivery via queue. A successful transport alone is not a steer receipt.
func steerCodex(ctx context.Context, threadID, expected, message string) (*SteerReceipt, error) {
	if strings.TrimSpace(message) == "" || threadID == "" {
		return nil, errors.New("thread and message required")
	}
	ctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	var c *codexUnixWSClient
	for _, path := range codexControlPaths() {
		client, loaded, err := openCodexControl(ctx, path)
		if err != nil {
			continue
		}
		if loaded[threadID] {
			c = client
			break
		}
		client.Close()
	}
	if c == nil {
		return nil, errCodexNotLoaded
	}
	defer c.Close()
	raw, err := c.call(100, "thread/turns/list", map[string]any{"threadId": threadID, "limit": 1, "sortDirection": "desc", "itemsView": "notLoaded"})
	if err != nil {
		return nil, err
	}
	var page struct{ Data []struct{ ID, Status string } }
	if err = json.Unmarshal(raw, &page); err != nil {
		return nil, err
	}
	if len(page.Data) == 0 || page.Data[0].Status != "inProgress" || page.Data[0].ID == "" {
		return nil, errCodexIdle
	}
	turn := page.Data[0].ID
	if expected != "" && turn != expected {
		return nil, &rpc.Error{Code: rpc.ErrTurnMismatchOrEnded, Message: fmt.Sprintf("expected turn %q differs from active Codex turn %q", expected, turn)}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	receipt := &SteerReceipt{TurnID: turn, EffectiveStrategy: "inject"}
	raw, err = c.call(101, "turn/steer", map[string]any{
		"threadId": threadID, "expectedTurnId": turn,
		"input": []map[string]any{{"type": "text", "text": message, "text_elements": []string{}}},
	})
	if err != nil {
		return receipt, fmt.Errorf("Codex steer not confirmed for %s: %w", turn, err)
	}
	var result struct{ TurnID string }
	if json.Unmarshal(raw, &result) != nil || result.TurnID != turn {
		return receipt, fmt.Errorf("invalid Codex steer receipt for turn %s", turn)
	}
	receipt.DeliveryStatus = "accepted_in_turn"
	return receipt, nil
}

// DeliverCodexMessage reserves a stable message ID before any external send.
// Ordinary peer messages and subscription notifications have identical routing.
func DeliverCodexMessage(ctx context.Context, st *store.Store, sess *store.Session, threadID string, msg *store.Message) (*RouteMessageResult, error) {
	inserted, err := st.SendMessageIdempotent(ctx, msg)
	if err != nil {
		return nil, err
	}
	if !inserted {
		rows, err := st.ListMessages(ctx, msg.ToURI, true, msg.ID, 1)
		if err != nil {
			return nil, err
		}
		if len(rows) != 1 {
			return nil, errors.New("message ID belongs to a different recipient")
		}
		return codexReceipt(rows[0], true), nil
	}
	text := msg.Body
	if !strings.EqualFold(msg.Channel, "watch") {
		text = fmt.Sprintf("[LAP Peer Message %s from %s]\n%s\n\n(After handling, acknowledge via agent_send({sessionUri: %q, mode: \"ack\", messageIds: [%q]}))", msg.ID, msg.FromURI, msg.Body, msg.ToURI, msg.ID)
	}
	receipt, err := steerCodex(ctx, threadID, "", text)
	var warning string
	switch {
	case err == nil:
		msg.SteeredTurnID = receipt.TurnID
	case receipt != nil:
		warning = err.Error() + "; not requeued to prevent duplicate delivery"
	case ctx.Err() != nil:
		warning = ctx.Err().Error()
	default:
		// Do not repeatedly resume a thread owned by another app-server. Keep
		// periodic progress in the inbox instead of flooding its visible queue.
		otherOwner := sess != nil && sess.Ownership == "attached" && (sess.Status == "running" || strings.Contains(sess.CapabilitiesJSON, "codex_writer_lock")) && !errors.Is(err, errCodexIdle)
		if otherOwner && msg.Channel == "watch" && strings.Contains(msg.Body, "event=turn_progress,") {
			warning = err.Error() + "; progress retained in LAP inbox"
			break
		}
		q, qErr := CodexQueueDetailed(ctx, threadID, text, !otherOwner)
		if qErr != nil {
			warning = qErr.Error()
		} else if !q.Resumed {
			msg.CodexQueued = true
			warning = q.Warning
			if warning == "" {
				warning = err.Error() + "; queued without resume"
			}
		} else {
			msg.CodexQueued = true
		}
	}
	if msg.SteeredTurnID != "" || (msg.CodexQueued && warning == "") {
		now := time.Now().UnixMilli()
		msg.DeliveredAt = &now
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := st.RecordCodexDelivery(writeCtx, msg); err != nil {
		return nil, err
	}
	res := codexReceipt(*msg, false)
	res.DeliveryWarning = warning
	if warning != "" {
		res.RecoveryHint = "Check the target thread and LAP inbox before retrying. Live steering requires the owning Codex app-server."
	}
	return res, nil
}

func codexReceipt(m store.Message, dup bool) *RouteMessageResult {
	r := &RouteMessageResult{MessageID: m.ID, DeliveryActual: "queued_mailbox", RecipientRead: m.AckedAt != nil, Deduplicated: dup, SteeredTurnID: m.SteeredTurnID, CodexQueued: m.CodexQueued}
	if m.SteeredTurnID != "" {
		r.DeliveryActual = "pushed_live"
	} else if m.DeliveredAt != nil {
		r.DeliveryActual = "codex_queue_resume"
		r.WakeupTriggered = true
	}
	return r
}
