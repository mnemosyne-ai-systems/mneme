package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/mnemosyne-ai-systems/mneme/pkg/cache"
	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

func newRecentHistoryTestStore(t *testing.T, max int) (*RedisRecentHistoryStore, *miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisRecentHistoryStore(client, time.Hour, max), mr, client
}

func recentTestMessage(tenant, sessionID, messageID string, at time.Time, content string) *models.HistoryMessage {
	return &models.HistoryMessage{
		MessageID: messageID,
		TenantID:  tenant,
		SessionID: sessionID,
		UserID:    "u1",
		Role:      models.RoleUser,
		Content:   content,
		CreatedAt: at,
	}
}

func messageIDs(msgs []*models.HistoryMessage) []string {
	ids := make([]string, 0, len(msgs))
	for _, msg := range msgs {
		ids = append(ids, msg.MessageID)
	}
	return ids
}

func TestRecentHistoryAppendReadAndDedup(t *testing.T) {
	ctx := context.Background()
	store, mr, _ := newRecentHistoryTestStore(t, 10)
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// 故意乱序写入，Recent 应按 created_at 升序返回。
	msgs := []*models.HistoryMessage{
		recentTestMessage("t1", "s1", "m3", base.Add(2*time.Minute), "three"),
		recentTestMessage("t1", "s1", "m1", base, "one"),
		recentTestMessage("t1", "s1", "m2", base.Add(time.Minute), "two"),
	}
	if err := store.Append(ctx, msgs); err != nil {
		t.Fatalf("append: %v", err)
	}

	got, err := store.Recent(ctx, "t1", "s1", 10)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if ids := fmt.Sprint(messageIDs(got)); ids != "[m1 m2 m3]" {
		t.Fatalf("ids = %s, want [m1 m2 m3]", ids)
	}

	// 重复投递同一批消息不应产生重复记录。
	if err := store.Append(ctx, msgs); err != nil {
		t.Fatalf("append duplicate: %v", err)
	}
	got, err = store.Recent(ctx, "t1", "s1", 10)
	if err != nil {
		t.Fatalf("recent after duplicate: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3 (%v)", len(got), messageIDs(got))
	}
	if n, err := mr.List(cache.RecentHistoryKey("t1", "s1")); err != nil || len(n) != 3 {
		t.Fatalf("list len = %d err = %v, want 3", len(n), err)
	}

	if ttl := mr.TTL(cache.RecentHistoryKey("t1", "s1")); ttl <= 0 || ttl > time.Hour {
		t.Errorf("list ttl = %v, want (0, 1h]", ttl)
	}
	if ttl := mr.TTL(cache.RecentHistoryIDsKey("t1", "s1")); ttl <= 0 || ttl > time.Hour {
		t.Errorf("ids ttl = %v, want (0, 1h]", ttl)
	}
}

func TestRecentHistoryTrimsOldMessages(t *testing.T) {
	ctx := context.Background()
	store, _, client := newRecentHistoryTestStore(t, 3)
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	for i := 0; i < 5; i++ {
		msg := recentTestMessage("t1", "s1", fmt.Sprintf("m%d", i), base.Add(time.Duration(i)*time.Minute), fmt.Sprintf("msg %d", i))
		if err := store.Append(ctx, []*models.HistoryMessage{msg}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	got, err := store.Recent(ctx, "t1", "s1", 10)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if ids := fmt.Sprint(messageIDs(got)); ids != "[m2 m3 m4]" {
		t.Fatalf("ids = %s, want [m2 m3 m4]", ids)
	}
	if n, err := client.ZCard(ctx, cache.RecentHistoryIDsKey("t1", "s1")).Result(); err != nil || n != 3 {
		t.Errorf("id zset card = %d err = %v, want 3", n, err)
	}
}

func TestRecentHistorySeparatesSessionsAndLimits(t *testing.T) {
	ctx := context.Background()
	store, _, _ := newRecentHistoryTestStore(t, 10)
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	if err := store.Append(ctx, []*models.HistoryMessage{
		recentTestMessage("t1", "s1", "s1m1", base, "s1 one"),
		recentTestMessage("t1", "s1", "s1m2", base.Add(time.Minute), "s1 two"),
		recentTestMessage("t1", "s2", "s2m1", base.Add(2*time.Minute), "s2 one"),
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	got, err := store.Recent(ctx, "t1", "s1", 1)
	if err != nil {
		t.Fatalf("recent s1: %v", err)
	}
	if ids := fmt.Sprint(messageIDs(got)); ids != "[s1m2]" {
		t.Fatalf("s1 ids = %s, want [s1m2]", ids)
	}
	got, err = store.Recent(ctx, "t1", "s2", 10)
	if err != nil {
		t.Fatalf("recent s2: %v", err)
	}
	if ids := fmt.Sprint(messageIDs(got)); ids != "[s2m1]" {
		t.Fatalf("s2 ids = %s, want [s2m1]", ids)
	}
}
