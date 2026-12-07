package service

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/mq"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
)

// BenefitConsumer idempotently processes both order.paid (grant) and order.refunded (revoke) events,
// including out-of-order delivery where order.refunded arrives before order.paid (tombstone pattern).
type BenefitConsumer struct {
	orders  *repo.OrderRepo
	metrics *metrics.Registry
	log     *slog.Logger
}

func NewBenefitConsumer(orders *repo.OrderRepo, m *metrics.Registry, log *slog.Logger) *BenefitConsumer {
	return &BenefitConsumer{orders: orders, metrics: m, log: log}
}

func (c *BenefitConsumer) HandleMessage(ctx context.Context, msg mq.Message) error {
	var ev OrderEventPayload
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		c.log.Error("invalid order event payload, skipping", "err", err)
		return nil
	}

	days := ev.Days
	if days <= 0 {
		if plan, ok := model.Catalog[ev.PlanCode]; ok {
			days = plan.Days
		} else {
			days = 30
		}
	}

	now := time.Now().UTC()
	switch ev.EventType {
	case EventTypeOrderPaid:
		created, err := c.orders.GrantBenefitIdempotent(ctx, &model.UserBenefit{
			UserID:    ev.UserID,
			OrderNo:   ev.OrderNo,
			PlanCode:  ev.PlanCode,
			Days:      days,
			Status:    model.BenefitStatusActive,
			GrantedAt: &now,
		})
		if err != nil {
			return err
		}
		if created && c.metrics != nil {
			c.metrics.BenefitsGrantedTotal.Add(1)
		}
		c.log.Info("processed order.paid benefit grant",
			"order_no", ev.OrderNo, "user_id", ev.UserID, "newly_granted", created)
		return nil

	case EventTypeOrderRefunded:
		changed, err := c.orders.RevokeBenefitIdempotent(ctx, ev.UserID, ev.OrderNo, ev.PlanCode, days, now)
		if err != nil {
			return err
		}
		if changed && c.metrics != nil {
			c.metrics.BenefitsRevokedTotal.Add(1)
		}
		c.log.Info("processed order.refunded benefit revoke",
			"order_no", ev.OrderNo, "user_id", ev.UserID, "revoked", changed)
		return nil

	default:
		return nil
	}
}

// SaveDeadLetter persists messages that exhausted in-partition consumer retries before committing offset.
func (c *BenefitConsumer) SaveDeadLetter(ctx context.Context, msg mq.Message, lastErr error) error {
	errMsg := ""
	if lastErr != nil {
		errMsg = lastErr.Error()
		if len(errMsg) > 500 {
			errMsg = errMsg[:500]
		}
	}
	return c.orders.SaveFailedConsumerEvent(ctx, &model.FailedConsumerEvent{
		Topic:     msg.Topic,
		MsgKey:    msg.Key,
		Payload:   string(msg.Value),
		LastError: errMsg,
		Status:    "PENDING",
	})
}
