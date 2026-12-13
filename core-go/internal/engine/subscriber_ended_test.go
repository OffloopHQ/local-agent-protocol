package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// A watch worker must stop once its subscriber's process has ended, instead of serving nobody
// until the subscription expires; a subscriber that is only idle keeps its watch.
func TestSubscriptionWorkerStopsWhenSubscriberEnded(t *testing.T) {
	cases := []struct {
		name       string
		subscriber store.Session
		wantClosed bool
	}{
		{
			name:       "managed subscriber stopped",
			subscriber: store.Session{SessionURI: "lap://mock/coord-ended", Driver: "mock", Ownership: "managed", Status: "stopped"},
			wantClosed: true,
		},
		{
			name:       "idle antigravity subscriber",
			subscriber: store.Session{SessionURI: "lap://antigravity/coord-idle", Driver: "antigravity", Ownership: "observed", Status: "stopped"},
			wantClosed: false,
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := isolateFinalOnlyEnv(t)
			ctx := context.Background()
			st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			now := time.Now().UnixMilli()
			targetURI := fmt.Sprintf("lap://antigravity/subscriber-ended-target-%d", i)
			transcriptPath := filepath.Join(tmp, "target.jsonl")
			writeFile(t, transcriptPath, strings.Join([]string{
				`{"type":"USER_INPUT","step_index":1,"content":"Run the checks"}`,
				`{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"make check"}}]}`,
			}, "\n")+"\n")

			subscriber := tc.subscriber
			subscriber.UpdatedAt = now
			if err := st.UpsertSessionsBatch(ctx, []*store.Session{
				&subscriber,
				{
					SessionURI:       targetURI,
					Driver:           "antigravity",
					Ownership:        "observed",
					Status:           "running",
					CapabilitiesJSON: fmt.Sprintf(`{"surface":"cli","transcriptPath":%q}`, transcriptPath),
					UpdatedAt:        now,
				},
			}); err != nil {
				t.Fatal(err)
			}

			sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
				ID:            fmt.Sprintf("sub-subscriber-ended-%d", i),
				TargetURI:     targetURI,
				SubscriberURI: subscriber.SessionURI,
				TurnScope:     "next",
				WaitUntil:     "quiescent",
				Status:        "active",
				EventFilter:   "final,blocker",
				ExpiresAtMs:   now + 60_000,
			})
			if err != nil {
				t.Fatal(err)
			}

			workerCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			workerDone := make(chan error, 1)
			go func() { workerDone <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID) }()

			select {
			case err := <-workerDone:
				if !tc.wantClosed {
					t.Fatalf("worker exited for a live subscriber: %v", err)
				}
				if err != nil {
					t.Fatalf("worker returned %v", err)
				}
			case <-time.After(3 * time.Second):
				if tc.wantClosed {
					t.Fatal("worker kept running after its subscriber ended")
				}
				cancel()
				<-workerDone
			}

			got, err := st.GetSubscription(ctx, sub.ID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantClosed {
				if got.Status != "cancelled" || got.LastError != subscriberEndedReason {
					t.Fatalf("subscription = status %q lastError %q, want cancelled / %q", got.Status, got.LastError, subscriberEndedReason)
				}
			} else if got.Status != "active" {
				t.Fatalf("subscription for a live subscriber became %q", got.Status)
			}
		})
	}
}
