package cache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestDistributedLockExclusionAndRelease(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	lock := NewDistributedLock(rdb)
	ctx := context.Background()

	unlock1, ok1 := lock.TryLock(ctx, "outbox-relay", 2*time.Second)
	require.True(t, ok1)

	_, ok2 := lock.TryLock(ctx, "outbox-relay", 2*time.Second)
	require.False(t, ok2, "second replica must not acquire lock while held")

	unlock1()

	unlock3, ok3 := lock.TryLock(ctx, "outbox-relay", 2*time.Second)
	require.True(t, ok3, "lock should be acquirable after owner releases via Lua")
	unlock3()
}
