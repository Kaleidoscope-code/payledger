package service

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/internal/mq"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
)

const maxOutboxRetries = 5

type OutboxRelay struct {
	orders    *repo.OrderRepo
	publisher mq.Publisher
	distLock  *cache.DistributedLock
	metrics   *metrics.Registry
	interval  time.Duration
	log       *slog.Logger
}

func NewOutboxRelay(orders *repo.OrderRepo, publisher mq.Publisher, distLock *cache.DistributedLock, m *metrics.Registry, interval time.Duration, log *slog.Logger) *OutboxRelay {
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	return &OutboxRelay{
		orders:    orders,
		publisher: publisher,
		distLock:  distLock,
		metrics:   m,
		interval:  interval,
		log:       log,
	}
}

func (r *OutboxRelay) FlushOnce(ctx context.Context) (int, error) {
	if r.distLock != nil {
		unlock, acquired := r.distLock.TryLock(ctx, "outbox-relay", 5*time.Second)
		if !acquired {
			return 0, nil
		}
		defer unlock()
	}

	events, err := r.orders.FetchPendingOutbox(ctx, time.Now().UTC(), 50)
	if err != nil {
		return 0, err
	}

	published := 0
	for _, ev := range events {
		err := r.publisher.Publish(ctx, mq.Message{
			Topic: ev.Topic,
			Key:   ev.AggregateID,
			Value: []byte(ev.Payload),
			Headers: map[string]string{
				"event_id":   ev.EventID,
				"event_type": ev.EventType,
			},
		})
		if err != nil {
			if r.metrics != nil {
				r.metrics.OutboxFailedTotal.Add(1)
			}
			nextRetryCount := ev.RetryCount + 1
			dead := nextRetryCount >= maxOutboxRetries
			backoffSec := math.Pow(2, float64(nextRetryCount))
			nextAt := time.Now().UTC().Add(time.Duration(backoffSec) * time.Second)
			_ = r.orders.MarkOutboxRetry(ctx, ev.ID, nextRetryCount, nextAt, err.Error(), dead)
			r.log.Warn("outbox publish failed, scheduled retry",
				"event_id", ev.EventID, "retry", nextRetryCount, "dead", dead, "err", err)
			continue
		}
		if err := r.orders.MarkOutboxPublished(ctx, ev.ID); err != nil {
			r.log.Error("mark outbox published failed", "event_id", ev.EventID, "err", err)
			continue
		}
		if r.metrics != nil {
			r.metrics.OutboxPublishedTotal.Add(1)
		}
		published++
	}
	return published, nil
}

func (r *OutboxRelay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := r.FlushOnce(ctx); err != nil && ctx.Err() == nil {
				r.log.Error("outbox relay tick failed", "err", err)
			}
		}
	}
}
