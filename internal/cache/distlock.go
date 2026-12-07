package cache

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// releaseLockScript atomically deletes the lock key only if the caller still owns the token.
var releaseLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

// DistributedLock prevents multi-replica background scanners (OutboxRelay, ExpireScanner)
// from concurrently executing duplicate scans.
type DistributedLock struct {
	rdb *redis.Client
}

func NewDistributedLock(rdb *redis.Client) *DistributedLock {
	return &DistributedLock{rdb: rdb}
}

// TryLock acquires key for ttl and returns (unlockFunc, acquired).
// When Redis is unconfigured (single-node dev/test), always returns acquired=true with a no-op unlock.
func (l *DistributedLock) TryLock(ctx context.Context, key string, ttl time.Duration) (func(), bool) {
	if l == nil || l.rdb == nil {
		return func() {}, true
	}
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	token := uuid.NewString()
	ok, err := l.rdb.SetNX(ctx, "payledger:lock:"+key, token, ttl).Result()
	if err != nil || !ok {
		return func() {}, false
	}
	return func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = releaseLockScript.Run(releaseCtx, l.rdb, []string{"payledger:lock:" + key}, token).Err()
	}, true
}
