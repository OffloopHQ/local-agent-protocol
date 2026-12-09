package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/uptrace/bun"
)

// MCPEventSubscription persists an external MCP Events (SEP-3415) webhook subscription.
type MCPEventSubscription struct {
	bun.BaseModel   `bun:"table:mcp_event_subscriptions,alias:mes"`
	ID              string `bun:"id,pk" json:"subscriptionId"`
	EventName       string `bun:"event_name,notnull" json:"name"`
	ArgumentsJSON   string `bun:"arguments_json,notnull" json:"argumentsJson,omitempty"`
	DeliveryMode    string `bun:"delivery_mode,notnull" json:"deliveryMode"`
	CallbackURL     string `bun:"callback_url,notnull" json:"callbackUrl"`
	SigningSecret   string `bun:"signing_secret,notnull" json:"-"`
	Status          string `bun:"status,notnull" json:"status"`
	Cursor          string `bun:"cursor,notnull" json:"cursor,omitempty"`
	ExpiresAtMs     int64  `bun:"expires_at_ms,notnull" json:"expiresAtMs,omitempty"`
	LastDeliveredAt int64  `bun:"last_delivered_at,notnull" json:"lastDeliveredAt,omitempty"`
	LastEventID     string `bun:"last_event_id,notnull" json:"lastEventId,omitempty"`
	LastError       string `bun:"last_error,notnull" json:"lastError,omitempty"`
	CreatedAt       int64  `bun:"created_at,notnull" json:"createdAt"`
	UpdatedAt       int64  `bun:"updated_at,notnull" json:"updatedAt"`
}

// UpsertMCPEventSubscription inserts or updates an MCP event webhook subscription.
func (s *Store) UpsertMCPEventSubscription(ctx context.Context, sub *MCPEventSubscription) error {
	now := time.Now().UnixMilli()
	if sub.ArgumentsJSON == "" {
		sub.ArgumentsJSON = "{}"
	}
	if sub.DeliveryMode == "" {
		sub.DeliveryMode = "webhook"
	}
	if sub.Status == "" {
		sub.Status = "active"
	}
	if sub.CreatedAt == 0 {
		sub.CreatedAt = now
	}
	sub.UpdatedAt = now

	_, err := s.db.NewInsert().
		Model(sub).
		On("CONFLICT (id) DO UPDATE").
		Set("event_name = EXCLUDED.event_name").
		Set("arguments_json = EXCLUDED.arguments_json").
		Set("delivery_mode = EXCLUDED.delivery_mode").
		Set("callback_url = EXCLUDED.callback_url").
		Set("signing_secret = EXCLUDED.signing_secret").
		Set("status = EXCLUDED.status").
		Set("cursor = EXCLUDED.cursor").
		Set("expires_at_ms = EXCLUDED.expires_at_ms").
		Set("updated_at = EXCLUDED.updated_at").
		Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// GetMCPEventSubscription looks up a subscription by ID.
func (s *Store) GetMCPEventSubscription(ctx context.Context, id string) (*MCPEventSubscription, error) {
	var sub MCPEventSubscription
	err := s.db.NewSelect().
		Model(&sub).
		Where("id = ?", strings.TrimSpace(id)).
		Scan(ctx)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &sub, nil
}

// ListActiveMCPEventSubscriptions returns active, unexpired subscriptions optionally filtered by eventName.
func (s *Store) ListActiveMCPEventSubscriptions(ctx context.Context, eventName string, nowMs int64) ([]MCPEventSubscription, error) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	var subs []MCPEventSubscription
	q := s.db.NewSelect().
		Model(&subs).
		Where("status = ?", "active").
		Where("(expires_at_ms = 0 OR expires_at_ms > ?)", nowMs)
	if name := strings.TrimSpace(eventName); name != "" {
		q = q.Where("event_name = ?", name)
	}
	err := q.Order("created_at ASC").Scan(ctx)
	if subs == nil {
		subs = []MCPEventSubscription{}
	}
	return subs, err
}

// DeleteMCPEventSubscription permanently deletes a subscription (removing its signing secret).
func (s *Store) DeleteMCPEventSubscription(ctx context.Context, id string) (bool, error) {
	res, err := s.db.NewDelete().
		Model((*MCPEventSubscription)(nil)).
		Where("id = ?", strings.TrimSpace(id)).
		Exec(ctx)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.NotifyStoreChanged()
	}
	return n > 0, nil
}

// RecordMCPEventDelivery updates delivery tracking fields on an MCP event subscription.
func (s *Store) RecordMCPEventDelivery(ctx context.Context, id, eventID, cursor, lastErr string, deliveredAtMs int64) error {
	now := time.Now().UnixMilli()
	q := s.db.NewUpdate().
		Model((*MCPEventSubscription)(nil)).
		Set("last_error = ?", lastErr).
		Set("updated_at = ?", now).
		Where("id = ?", strings.TrimSpace(id))
	if eventID != "" {
		q = q.Set("last_event_id = ?", eventID)
	}
	if cursor != "" {
		q = q.Set("cursor = ?", cursor)
	}
	if deliveredAtMs > 0 {
		q = q.Set("last_delivered_at = ?", deliveredAtMs)
	}
	_, err := q.Exec(ctx)
	return err
}
