package snowflake

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSnowflakeMonotonicAndConcurrentUnique(t *testing.T) {
	gen, err := New(7)
	require.NoError(t, err)

	const goroutines = 16
	const perG = 200
	results := make(chan int64, goroutines*perG)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			var prev int64
			for j := 0; j < perG; j++ {
				id, err := gen.NextID()
				require.NoError(t, err)
				require.Greater(t, id, prev)
				prev = id
				results <- id
			}
		}()
	}
	wg.Wait()
	close(results)

	seen := make(map[int64]struct{}, goroutines*perG)
	for id := range results {
		_, dup := seen[id]
		require.False(t, dup, "duplicate snowflake id %d", id)
		seen[id] = struct{}{}
	}
	require.Len(t, seen, goroutines*perG)
}
