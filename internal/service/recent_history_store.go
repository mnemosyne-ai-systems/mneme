package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mnemosyne-ai-systems/mneme/pkg/cache"
	"github.com/mnemosyne-ai-systems/mneme/pkg/metrics"
	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

const (
	defaultRecentHistoryTTL      = time.Hour
	defaultRecentHistoryMax      = 200
	recentHistoryRollbackTimeout = 500 * time.Millisecond
)

// RecentHistoryStore 保存写入后立即可读的最近历史消息。
// 它只承担读路径的实时可见性，不替代 ClickHouse 的持久化。
type RecentHistoryStore interface {
	// Append 幂等追加一批消息；同一 message_id 只会保留一条。
	Append(ctx context.Context, msgs []*models.HistoryMessage) error
	// Recent 返回会话最近的 limit 条消息（按 created_at 升序）。
	Recent(ctx context.Context, tenant, sessionID string, limit int) ([]*models.HistoryMessage, error)
}

// RedisRecentHistoryStore 使用 Redis List 保存最近消息，并用 ZSET 做 message_id 去重。
// List 头部是最新消息，尾部是最旧消息；超过 max 后由 LTRIM 截断。
type RedisRecentHistoryStore struct {
	client redis.UniversalClient
	ttl    time.Duration
	max    int
}

// NewRedisRecentHistoryStore 创建最近历史缓存；client 为 nil 时返回 nil（读路径自动回退 ClickHouse）。
func NewRedisRecentHistoryStore(client redis.UniversalClient, ttl time.Duration, max int) *RedisRecentHistoryStore {
	if client == nil {
		return nil
	}
	if ttl <= 0 {
		ttl = defaultRecentHistoryTTL
	}
	if max <= 0 {
		max = defaultRecentHistoryMax
	}
	return &RedisRecentHistoryStore{client: client, ttl: ttl, max: max}
}

type recentHistorySessionKey struct {
	tenant    string
	sessionID string
}

// Append 按 (tenant, session_id) 分组写入，避免一个批次跨会话时互相干扰。
func (s *RedisRecentHistoryStore) Append(ctx context.Context, msgs []*models.HistoryMessage) error {
	if s == nil || len(msgs) == 0 {
		return nil
	}

	groups := make(map[recentHistorySessionKey][]*models.HistoryMessage)
	for _, msg := range msgs {
		if msg == nil || msg.TenantID == "" || msg.SessionID == "" || msg.MessageID == "" {
			continue
		}
		key := recentHistorySessionKey{tenant: msg.TenantID, sessionID: msg.SessionID}
		groups[key] = append(groups[key], msg)
	}

	var firstErr error
	for key, group := range groups {
		if err := s.appendGroup(ctx, key, group); err != nil {
			metrics.RecentHistoryOperationsTotal.WithLabelValues("write", "error").Inc()
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		metrics.RecentHistoryOperationsTotal.WithLabelValues("write", "ok").Inc()
	}
	return firstErr
}

func (s *RedisRecentHistoryStore) appendGroup(ctx context.Context, key recentHistorySessionKey, msgs []*models.HistoryMessage) error {
	listKey := cache.RecentHistoryKey(key.tenant, key.sessionID)
	idsKey := cache.RecentHistoryIDsKey(key.tenant, key.sessionID)

	// 先按时间升序，后续 LPUSH 时最新的消息自然落到 List 头部。
	sort.SliceStable(msgs, func(i, j int) bool {
		return msgs[i].CreatedAt.Before(msgs[j].CreatedAt)
	})

	// ZADD 的返回值决定是否需要 LPUSH：重复投递的 message_id 不会把 List 撑大。
	// 用 ZSET 而不是 SET，便于按 created_at 把去重集合也裁剪到 max 条。
	pipe := s.client.Pipeline()
	addedCmds := make([]*redis.IntCmd, len(msgs))
	for i, msg := range msgs {
		addedCmds[i] = pipe.ZAdd(ctx, idsKey, redis.Z{
			Score:  float64(msg.CreatedAt.UnixMilli()),
			Member: msg.MessageID,
		})
	}
	// 部分命令可能已成功；下面按单个命令的返回值判断。
	_, addErr := pipe.Exec(ctx)

	values := make([]interface{}, 0, len(msgs))
	addedIDs := make([]interface{}, 0, len(msgs))
	for i, msg := range msgs {
		if addedCmds[i].Val() != 1 {
			continue
		}
		raw, err := json.Marshal(msg)
		if err != nil {
			continue
		}
		values = append(values, raw)
		addedIDs = append(addedIDs, msg.MessageID)
	}

	pipe = s.client.Pipeline()
	if len(values) > 0 {
		pipe.LPush(ctx, listKey, values...)
	}
	// 即使本批全是重复消息，也刷新一次 TTL，避免活跃会话的热缓存先过期。
	pipe.LTrim(ctx, listKey, 0, int64(s.max-1))
	pipe.ZRemRangeByRank(ctx, idsKey, 0, int64(-s.max-1))
	if s.ttl > 0 {
		pipe.Expire(ctx, listKey, s.ttl)
		pipe.Expire(ctx, idsKey, s.ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		// 回滚去重标记，允许后续重试重新写入；失败时仍以 ClickHouse 为准。
		if len(addedIDs) > 0 {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recentHistoryRollbackTimeout)
			_ = s.client.ZRem(rollbackCtx, idsKey, addedIDs...).Err()
			cancel()
		}
		return fmt.Errorf("recent history: append: %w", err)
	}

	metrics.RecentHistoryMessagesTotal.WithLabelValues("write").Add(float64(len(values)))
	if addErr != nil {
		return fmt.Errorf("recent history: zadd: %w", addErr)
	}
	return nil
}

// Recent 读取最近 limit 条消息，按 created_at 升序返回。
func (s *RedisRecentHistoryStore) Recent(ctx context.Context, tenant, sessionID string, limit int) ([]*models.HistoryMessage, error) {
	if s == nil {
		return nil, nil
	}
	if limit <= 0 || limit > s.max {
		limit = s.max
	}
	raw, err := s.client.LRange(ctx, cache.RecentHistoryKey(tenant, sessionID), 0, int64(limit-1)).Result()
	if err != nil {
		metrics.RecentHistoryOperationsTotal.WithLabelValues("read", "error").Inc()
		return nil, fmt.Errorf("recent history: lrange: %w", err)
	}

	// List 是新的在前；先按新到旧去重，再按 created_at 排序。
	// 并发写入时 List 的插入顺序可能与时间顺序不完全一致，排序保证返回契约稳定。
	out := make([]*models.HistoryMessage, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, item := range raw {
		var msg models.HistoryMessage
		if err := json.Unmarshal([]byte(item), &msg); err != nil {
			continue
		}
		if msg.MessageID == "" || msg.TenantID != tenant || msg.SessionID != sessionID {
			continue
		}
		if _, ok := seen[msg.MessageID]; ok {
			continue
		}
		seen[msg.MessageID] = struct{}{}
		out = append(out, &msg)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].MessageID < out[j].MessageID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})

	result := "hit"
	if len(out) == 0 {
		result = "miss"
	}
	metrics.RecentHistoryOperationsTotal.WithLabelValues("read", result).Inc()
	metrics.RecentHistoryMessagesTotal.WithLabelValues("read").Add(float64(len(out)))
	return out, nil
}
