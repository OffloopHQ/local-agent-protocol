package store

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestMultiConnectionReadWriteTxNoBusySnapshot verifies that opening state.db across multiple
// independent Store handles (simulating concurrent OS processes: PeerHost, CLI send --bg,
// watch-session, and inbox readers) never aborts with SQLITE_BUSY_SNAPSHOT during concurrent
// read-modify-write transactions (`BEGIN IMMEDIATE` via `_txlock=immediate`).
func TestMultiConnectionReadWriteTxNoBusySnapshot(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	const numHandles = 8
	const iters = 25

	stores := make([]*Store, numHandles)
	for i := 0; i < numHandles; i++ {
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("store.Open[%d]: %v", i, err)
		}
		stores[i] = st
		t.Cleanup(func() { _ = st.Close() })
	}

	now := time.Now().UnixMilli()
	targetURI := "lap://mock/sess-txlock-target"
	if err := stores[0].UpsertSession(ctx, &Session{
		SessionURI: targetURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "running",
		UpdatedAt:  now,
	}); err != nil {
		t.Fatal(err)
	}

	sub, _, err := stores[0].CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:              "sub-txlock-shared",
		DedupKey:        "txlock-dedup",
		TargetURI:       targetURI,
		SubscriberURI:   "lap://antigravity/coord-txlock",
		TurnScope:       "next",
		WaitUntil:       "quiescent",
		BaselineTurnSeq: 1,
		Once:            true,
		Status:          "active",
		EventFilter:     "final,blocker",
		ExpiresAtMs:     now + 60_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numHandles*iters*4)

	for h := 0; h < numHandles; h++ {
		wg.Add(1)
		go func(idx int, st *Store) {
			defer wg.Done()
			pid := 10000 + idx
			for iter := 0; iter < iters; iter++ {
				if _, err := st.TryAcquireSubscriptionLease(ctx, sub.ID, pid, 5*time.Second); err != nil {
					errCh <- fmt.Errorf("handle %d iter %d TryAcquireSubscriptionLease: %w", idx, iter, err)
					return
				}
				if _, err := st.RenewSubscriptionLease(ctx, sub.ID, pid, 5*time.Second); err != nil {
					errCh <- fmt.Errorf("handle %d iter %d RenewSubscriptionLease: %w", idx, iter, err)
					return
				}
				if err := st.UpsertSession(ctx, &Session{
					SessionURI: targetURI,
					Driver:     "mock",
					Ownership:  "managed",
					Status:     "running",
					UpdatedAt:  time.Now().UnixMilli(),
				}); err != nil {
					errCh <- fmt.Errorf("handle %d iter %d UpsertSession: %w", idx, iter, err)
					return
				}
				if _, _, err := st.AppendLifecycleEvent(ctx, &LifecycleEvent{
					EventID:    fmt.Sprintf("ev-h%d-i%d", idx, iter),
					SessionURI: targetURI,
					TurnID:     fmt.Sprintf("turn-%d", iter),
					TurnSeq:    int64(iter + 1),
					Method:     "event.turn",
					Kind:       "turn_started",
					Status:     "running",
					CreatedAt:  time.Now().UnixMilli(),
				}); err != nil {
					errCh <- fmt.Errorf("handle %d iter %d AppendLifecycleEvent: %w", idx, iter, err)
					return
				}
			}
		}(h, stores[h])
	}

	wg.Wait()
	close(errCh)

	for e := range errCh {
		t.Fatalf("concurrent multi-connection SQLite tx failed: %v", e)
	}
}
