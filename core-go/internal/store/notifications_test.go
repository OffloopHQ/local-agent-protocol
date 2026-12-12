package store

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestNotificationCursorUpgradeAndBurst(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	old := applySubsetMigrations(t, path, "0001_init.sql", "0002_lifecycle_subscriptions.sql", "0003_progress_and_patrol.sql", "0004_subscription_event_filter.sql", "0005_mcp_event_subscriptions.sql", "0006_codex_delivery.sql")
	defer old.Close()
	// Include the manual workstation fix and both unread and acknowledged history.
	if _, err := old.Exec(`CREATE INDEX idx_messages_unread_created_desc ON messages(created_at DESC) WHERE acked_at IS NULL;
 INSERT INTO messages(id,from_uri,body,created_at,acked_at) VALUES('old','src','old',555,NULL),('acked','src','acked',555,9)`); err != nil {
		t.Fatal(err)
	}
	st, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cursor, ev, err := st.NotificationHeads(ctx)
	if err != nil || cursor != 1 || ev != 0 {
		t.Fatalf("history heads = %d %d %v", cursor, ev, err)
	}
	// A legacy client inserting after the upgrade still participates.
	for i := range 251 {
		if _, err := old.Exec(`INSERT INTO messages(id,from_uri,body,created_at) VALUES(?, 'src','body',?)`, fmt.Sprint(i), 555-i%2); err != nil {
			t.Fatal(err)
		}
	}
	high, _, err := st.NotificationHeads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AckMessages(ctx, []string{"1", "250"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SendMessage(ctx, &Message{ID: "future", FromURI: "src", Body: "next", CreatedAt: 1}); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for cursor < high {
		batch, next, err := st.UnreadArrivals(ctx, cursor, high)
		if err != nil || next <= cursor || len(batch) > 100 {
			t.Fatalf("cursor=%d next=%d len=%d err=%v", cursor, next, len(batch), err)
		}
		for _, m := range batch {
			if m.FromURI != "src" || m.Body != "body" || m.AckedAt != nil {
				t.Fatalf("bad payload at %d", next)
			}
			ids = append(ids, m.ID)
		}
		cursor = next
	}
	if len(ids) != 249 || ids[0] != "0" || ids[1] != "2" || ids[248] != "249" {
		t.Fatalf("lost or replayed arrivals: %v", ids)
	}
	if _, err := st.AckMessages(ctx, append(ids, "future", "old")); err != nil {
		t.Fatal(err)
	}
	if n, _, err := st.NotificationHeads(ctx); err != nil || n != 0 {
		t.Fatalf("arrivals not pruned: %d %v", n, err)
	}
	if err := st.SendMessage(ctx, &Message{ID: "later", FromURI: "src", Body: "later", CreatedAt: 1}); err != nil {
		t.Fatal(err)
	}
	last, _, err := st.NotificationHeads(ctx)
	if err != nil || last <= high {
		t.Fatal("sequence reused after ack", last, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, next, err := st.UnreadArrivals(canceled, cursor, last); err == nil || next != cursor {
		t.Fatal("advanced on failure", next, err)
	}
}

func BenchmarkNotificationIdle(b *testing.B) {
	st, err := Open(b.Context(), filepath.Join(b.TempDir(), "state.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	if _, err := st.sqldb.Exec(`WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<3000)
 INSERT INTO messages(id,from_uri,body,created_at) SELECT printf('m%d',i),'src',?,i FROM ids`, strings.Repeat("a", 1024)); err != nil {
		b.Fatal(err)
	}
	b.Run("Read100IndexedBodies", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := st.ListAllUnreadMessages(b.Context(), 100); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReadTwoHeads", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := st.NotificationHeads(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
	})
}
