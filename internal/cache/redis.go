package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
)

const nullSentinel = "__NULL__"

// AccountSummary is the cached read-model for user account queries.
type AccountSummary struct {
	AccountID      int64  `json:"account_id"`
	UserID         int64  `json:"user_id"`
	AvailableCents int64  `json:"available_cents"`
	FrozenCents    int64  `json:"frozen_cents"`
	Currency       string `json:"currency"`
	Version        int64  `json:"version"`
}

// AccountCache implements Cache-Aside with:
// 1. Random TTL jitter to prevent cache avalanche;
// 2. Short-lived NULL sentinel to prevent cache penetration;
// 3. singleflight to coalesce concurrent DB fan-out on hot-key expiry (cache breakdown).
type AccountCache struct {
	rdb     *redis.Client
	baseTTL time.Duration
	nullTTL time.Duration
	sf      singleflight.Group

	dbLoaderCalls atomic.Int64
	cacheHits     atomic.Int64
	sfSharedHits  atomic.Int64
}

func NewAccountCache(rdb *redis.Client, baseTTL time.Duration) *AccountCache {
	if baseTTL <= 0 {
		baseTTL = 2 * time.Minute
	}
	return &AccountCache{
		rdb:     rdb,
		baseTTL: baseTTL,
		nullTTL: 15 * time.Second,
	}
}

func accountKey(userID int64) string {
	return fmt.Sprintf("payledger:acct:%d", userID)
}

func (c *AccountCache) GetOrLoad(
	ctx context.Context,
	userID int64,
	loader func(context.Context) (*AccountSummary, error),
) (*AccountSummary, error) {
	if c == nil || c.rdb == nil {
		c.dbLoaderCalls.Add(1)
		return loader(ctx)
	}

	key := accountKey(userID)
	val, err := c.rdb.Get(ctx, key).Result()
	if err == nil {
		c.cacheHits.Add(1)
		if val == nullSentinel {
			return nil, errcode.ErrNotFound.WithMessage("account not found")
		}
		var summary AccountSummary
		if uErr := json.Unmarshal([]byte(val), &summary); uErr == nil {
			return &summary, nil
		}
	}

	res, err, shared := c.sf.Do(key, func() (any, error) {
		if reVal, rErr := c.rdb.Get(ctx, key).Result(); rErr == nil {
			c.cacheHits.Add(1)
			if reVal == nullSentinel {
				return nil, errcode.ErrNotFound.WithMessage("account not found")
			}
			var summary AccountSummary
			if uErr := json.Unmarshal([]byte(reVal), &summary); uErr == nil {
				return &summary, nil
			}
		}

		c.dbLoaderCalls.Add(1)
		summary, loadErr := loader(ctx)
		if loadErr != nil {
			if errors.Is(loadErr, errcode.ErrNotFound) || errcode.AsAppError(loadErr).Code == errcode.ErrNotFound.Code {
				_ = c.rdb.Set(ctx, key, nullSentinel, c.nullTTL).Err()
			}
			return nil, loadErr
		}
		if b, mErr := json.Marshal(summary); mErr == nil {
			jitter := time.Duration(rand.Int64N(int64(c.baseTTL/5) + 1))
			_ = c.rdb.Set(ctx, key, b, c.baseTTL+jitter).Err()
		}
		return summary, nil
	})
	if shared {
		c.sfSharedHits.Add(1)
	}
	if err != nil {
		return nil, err
	}
	return res.(*AccountSummary), nil
}

func (c *AccountCache) Invalidate(ctx context.Context, userID int64) {
	if c == nil || c.rdb == nil {
		return
	}
	_ = c.rdb.Del(ctx, accountKey(userID)).Err()
}

func (c *AccountCache) Stats() (cacheHits, dbLoads, sfShared int64) {
	return c.cacheHits.Load(), c.dbLoaderCalls.Load(), c.sfSharedHits.Load()
}

// slidingWindowScript atomically enforces a Redis ZSET sliding window rate limit.
// KEYS[1] = rate limit key
// ARGV[1] = now (unix ms)
// ARGV[2] = window size (ms)
// ARGV[3] = max allowed requests
// ARGV[4] = unique request member
var slidingWindowScript = redis.NewScript(`
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call("ZREMRANGEBYSCORE", key, 0, now - window)
local count = redis.call("ZCARD", key)
if count >= limit then
    return {0, count}
end
redis.call("ZADD", key, now, member)
redis.call("PEXPIRE", key, window + 1000)
return {1, count + 1}
`)

type SlidingWindowLimiter struct {
	rdb    *redis.Client
	limit  int
	window time.Duration
	seq    atomic.Uint64
}

func NewSlidingWindowLimiter(rdb *redis.Client, limit int, window time.Duration) *SlidingWindowLimiter {
	if limit <= 0 {
		limit = 60
	}
	if window <= 0 {
		window = time.Minute
	}
	return &SlidingWindowLimiter{
		rdb:    rdb,
		limit:  limit,
		window: window,
	}
}

func (l *SlidingWindowLimiter) Allow(ctx context.Context, subject string) (bool, int64, error) {
	if l == nil || l.rdb == nil {
		return true, 0, nil
	}
	nowMs := time.Now().UnixMilli()
	member := fmt.Sprintf("%d-%d", nowMs, l.seq.Add(1))
	res, err := slidingWindowScript.Run(ctx, l.rdb, []string{"payledger:rl:" + subject}, nowMs, l.window.Milliseconds(), l.limit, member).Slice()
	if err != nil {
		return true, 0, err
	}
	if len(res) < 2 {
		return true, 0, nil
	}
	allowed, _ := res[0].(int64)
	count, _ := res[1].(int64)
	return allowed == 1, count, nil
}
