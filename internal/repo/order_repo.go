package repo

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
)

type OrderRepo struct {
	db *gorm.DB
}

func NewOrderRepo(db *gorm.DB) *OrderRepo {
	return &OrderRepo{db: db}
}

// CreateIdempotent inserts an order protected by unique (user_id, idempotency_key).
// If the same key is replayed with DIFFERENT plan_code or amount_cents, returns ErrConflict.
func (r *OrderRepo) CreateIdempotent(ctx context.Context, order *model.Order) (*model.Order, bool, error) {
	err := r.db.WithContext(ctx).Create(order).Error
	if err == nil {
		return order, true, nil
	}
	if !isUniqueConstraintErr(err) {
		return nil, false, errcode.ErrInternal.WithCause(err)
	}

	var existing model.Order
	if qErr := r.db.WithContext(ctx).
		Where("user_id = ? AND idempotency_key = ?", order.UserID, order.IdempotencyKey).
		First(&existing).Error; qErr != nil {
		return nil, false, errcode.ErrInternal.WithCause(qErr)
	}
	if existing.PlanCode != order.PlanCode || existing.AmountCents != order.AmountCents {
		return nil, false, errcode.ErrConflict.WithMessage("idempotency key reused with different plan or amount")
	}
	return &existing, false, nil
}

func (r *OrderRepo) GetByOrderNo(ctx context.Context, orderNo string) (*model.Order, error) {
	var o model.Order
	err := r.db.WithContext(ctx).Where("order_no = ?", orderNo).First(&o).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, errcode.ErrNotFound.WithMessage("order not found")
		}
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return &o, nil
}

func (r *OrderRepo) TransitionStatus(
	ctx context.Context,
	orderNo string,
	fromStatus model.OrderStatus,
	toStatus model.OrderStatus,
	expectedVersion int64,
	extraFields map[string]any,
	outbox *model.OutboxEvent,
) error {
	if !model.CanTransition(fromStatus, toStatus) {
		return errcode.ErrInvalidTransition.WithMessage("invalid state transition: " + string(fromStatus) + " -> " + string(toStatus))
	}

	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		updates := map[string]any{
			"status":     toStatus,
			"version":    expectedVersion + 1,
			"updated_at": time.Now().UTC(),
		}
		for k, v := range extraFields {
			updates[k] = v
		}

		res := tx.Model(&model.Order{}).
			Where("order_no = ? AND status = ? AND version = ?", orderNo, fromStatus, expectedVersion).
			Updates(updates)
		if res.Error != nil {
			return errcode.ErrInternal.WithCause(res.Error)
		}
		if res.RowsAffected == 0 {
			return errcode.ErrOptimisticLock.WithMessage("order status changed concurrently")
		}

		if outbox != nil {
			if err := tx.Create(outbox).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return nil
				}
				return errcode.ErrInternal.WithCause(err)
			}
		}
		return nil
	})
}

func (r *OrderRepo) ListExpiredUnpaid(ctx context.Context, now time.Time, limit int) ([]model.Order, error) {
	if limit <= 0 {
		limit = 50
	}
	var orders []model.Order
	err := r.db.WithContext(ctx).
		Where("status IN ? AND expire_at <= ?", []model.OrderStatus{model.OrderStatusCreated, model.OrderStatusPaying}, now).
		Order("expire_at ASC").
		Limit(limit).
		Find(&orders).Error
	if err != nil {
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return orders, nil
}

func (r *OrderRepo) ListStuckRefunding(ctx context.Context, updatedBefore time.Time, limit int) ([]model.Order, error) {
	if limit <= 0 {
		limit = 50
	}
	var orders []model.Order
	err := r.db.WithContext(ctx).
		Where("status = ? AND updated_at <= ?", model.OrderStatusRefunding, updatedBefore).
		Order("updated_at ASC").
		Limit(limit).
		Find(&orders).Error
	if err != nil {
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return orders, nil
}

func (r *OrderRepo) ListOrdersByNos(ctx context.Context, orderNos []string) ([]model.Order, error) {
	if len(orderNos) == 0 {
		return nil, nil
	}
	var orders []model.Order
	err := r.db.WithContext(ctx).Where("order_no IN ?", orderNos).Find(&orders).Error
	return orders, err
}

func (r *OrderRepo) ListPaidOrders(ctx context.Context, limit int) ([]model.Order, error) {
	if limit <= 0 {
		limit = 500
	}
	var orders []model.Order
	err := r.db.WithContext(ctx).Where("status = ?", model.OrderStatusPaid).Order("id DESC").Limit(limit).Find(&orders).Error
	return orders, err
}

func (r *OrderRepo) FetchPendingOutbox(ctx context.Context, now time.Time, limit int) ([]model.OutboxEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	var events []model.OutboxEvent
	err := r.db.WithContext(ctx).
		Where("status = ? AND next_retry_at <= ?", model.OutboxPending, now).
		Order("id ASC").
		Limit(limit).
		Find(&events).Error
	if err != nil {
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return events, nil
}

func (r *OrderRepo) ListOutboxByAggregate(ctx context.Context, aggregateID string) ([]model.OutboxEvent, error) {
	var events []model.OutboxEvent
	err := r.db.WithContext(ctx).Where("aggregate_id = ?", aggregateID).Order("id ASC").Find(&events).Error
	return events, err
}

func (r *OrderRepo) MarkOutboxPublished(ctx context.Context, id int64) error {
	return r.db.WithContext(ctx).Model(&model.OutboxEvent{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"status":     model.OutboxPublished,
			"updated_at": time.Now().UTC(),
		}).Error
}

func (r *OrderRepo) MarkOutboxRetry(ctx context.Context, id int64, retryCount int, nextRetryAt time.Time, lastErr string, dead bool) error {
	status := model.OutboxPending
	if dead {
		status = model.OutboxDead
	}
	if len(lastErr) > 500 {
		lastErr = lastErr[:500]
	}
	return r.db.WithContext(ctx).Model(&model.OutboxEvent{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"status":        status,
			"retry_count":   retryCount,
			"next_retry_at": nextRetryAt,
			"last_error":    lastErr,
			"updated_at":    time.Now().UTC(),
		}).Error
}

// GrantBenefitIdempotent activates membership benefit for order_no.
// If a REVOKED tombstone already exists (out-of-order refund arrived before paid), does NOT re-activate.
func (r *OrderRepo) GrantBenefitIdempotent(ctx context.Context, b *model.UserBenefit) (bool, error) {
	err := r.db.WithContext(ctx).Create(b).Error
	if err == nil {
		return true, nil
	}
	if isUniqueConstraintErr(err) {
		return false, nil
	}
	return false, errcode.ErrInternal.WithCause(err)
}

// RevokeBenefitIdempotent marks an existing benefit as REVOKED, or inserts a REVOKED tombstone
// when order.refunded arrives out-of-order before order.paid.
func (r *OrderRepo) RevokeBenefitIdempotent(ctx context.Context, userID int64, orderNo, planCode string, days int, revokedAt time.Time) (bool, error) {
	var changed bool
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.UserBenefit
		err := tx.Where("order_no = ?", orderNo).First(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			tombstone := model.UserBenefit{
				UserID:    userID,
				OrderNo:   orderNo,
				PlanCode:  planCode,
				Days:      days,
				Status:    model.BenefitStatusRevoked,
				RevokedAt: &revokedAt,
			}
			if cErr := tx.Create(&tombstone).Error; cErr != nil {
				if isUniqueConstraintErr(cErr) {
					return tx.Model(&model.UserBenefit{}).
						Where("order_no = ? AND status != ?", orderNo, model.BenefitStatusRevoked).
						Updates(map[string]any{"status": model.BenefitStatusRevoked, "revoked_at": &revokedAt, "updated_at": time.Now().UTC()}).Error
				}
				return errcode.ErrInternal.WithCause(cErr)
			}
			changed = true
			return nil
		}
		if err != nil {
			return errcode.ErrInternal.WithCause(err)
		}
		if existing.Status == model.BenefitStatusRevoked {
			return nil
		}
		res := tx.Model(&model.UserBenefit{}).
			Where("order_no = ? AND status = ?", orderNo, model.BenefitStatusActive).
			Updates(map[string]any{
				"status":     model.BenefitStatusRevoked,
				"revoked_at": &revokedAt,
				"updated_at": time.Now().UTC(),
			})
		if res.Error != nil {
			return errcode.ErrInternal.WithCause(res.Error)
		}
		changed = res.RowsAffected > 0
		return nil
	})
	return changed, err
}

func (r *OrderRepo) ListBenefitsByUserID(ctx context.Context, userID int64) ([]model.UserBenefit, error) {
	var list []model.UserBenefit
	if err := r.db.WithContext(ctx).Where("user_id = ?", userID).Order("id DESC").Find(&list).Error; err != nil {
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return list, nil
}

func (r *OrderRepo) SaveFailedConsumerEvent(ctx context.Context, ev *model.FailedConsumerEvent) error {
	return r.db.WithContext(ctx).Create(ev).Error
}

func (r *OrderRepo) ListFailedConsumerEvents(ctx context.Context, limit int) ([]model.FailedConsumerEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	var list []model.FailedConsumerEvent
	err := r.db.WithContext(ctx).Order("id DESC").Limit(limit).Find(&list).Error
	return list, err
}

func (r *OrderRepo) SaveReconciliationDiscrepancy(ctx context.Context, d *model.ReconciliationDiscrepancy) error {
	return r.db.WithContext(ctx).Create(d).Error
}
