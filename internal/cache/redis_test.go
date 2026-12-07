package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
)

func TestAccountCacheSingleflightAndPenetration(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	ac := NewAccountCache(rdb, time.Minute)

	// 1. Hot-key breakdown protection: 50 concurrent goroutines hit loader only once.
	var loaderCount atomic.Int64
	const concurrency = 50
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			res, err := ac.GetOrLoad(context.Background(), 42, func(ctx context.Context) (*AccountSummary, error) {
				loaderCount.Add(1)
				time.Sleep(25 * time.Millisecond)
				return &AccountSummary{AccountID: 1, UserID: 42, AvailableCents: 10000, Currency: "CNY"}, nil
			})
			require.NoError(t, err)
			require.Equal(t, int64(10000), res.AvailableCents)
		}()
	}
	wg.Wait()
	require.Equal(t, int64(1), loaderCount.Load(), "singleflight should coalesce 50 concurrent loads into 1 DB call")

	// Subsequent read hits Redis directly.
	res, err := ac.GetOrLoad(context.Background(), 42, func(ctx context.Context) (*AccountSummary, error) {
		loaderCount.Add(1)
		return nil, errcode.ErrInternal
	})
	require.NoError(t, err)
	require.Equal(t, int64(10000), res.AvailableCents)
	require.Equal(t, int64(1), loaderCount.Load())

	// 2. Cache penetration protection: non-existent user caches NULL sentinel.
	var missLoads atomic.Int64
	for i := 0; i < 5; i++ {
		_, err := ac.GetOrLoad(context.Background(), 999999, func(ctx context.Context) (*AccountSummary, error) {
			missLoads.Add(1)
			return nil, errcode.ErrNotFound
		})
		require.Error(t, err)
	}
	require.Equal(t, int64(1), missLoads.Load(), "NULL sentinel should stop repeated penetration queries")

	// 3. Invalidate clears cache and triggers reload.
	ac.Invalidate(context.Background(), 42)
	res, err = ac.GetOrLoad(context.Background(), 42, func(ctx context.Context) (*AccountSummary, error) {
		loaderCount.Add(1)
		return &AccountSummary{AccountID: 1, UserID: 42, AvailableCents: 7100, Currency: "CNY"}, nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(7100), res.AvailableCents)
	require.Equal(t, int64(2), loaderCount.Load())
}

func TestSlidingWindowLimiterLua(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	limiter := NewSlidingWindowLimiter(rdb, 3, 200*time.Millisecond)
	ctx := context.Background()

	for i := 1; i <= 3; i++ {
		ok, count, err := limiter.Allow(ctx, "user-1:/api/v1/orders")
		require.NoError(t, err)
		require.True(t, ok, "request %d should be allowed", i)
		require.Equal(t, int64(i), count)
	}

	ok, count, err := limiter.Allow(ctx, "user-1:/api/v1/orders")
	require.NoError(t, err)
	require.False(t, ok, "4th request inside window should be rejected")
	require.Equal(t, int64(3), count)

	time.Sleep(250 * time.Millisecond)
	ok, _, err = limiter.Allow(ctx, "user-1:/api/v1/orders")
	require.NoError(t, err)
	require.True(t, ok, "request after sliding window expires should pass")
}
