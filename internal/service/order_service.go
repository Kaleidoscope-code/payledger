package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	ledgerv1 "github.com/Kaleidoscope-code/payledger/api/gen/ledger/v1"
	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/internal/grpcclient"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
	"github.com/Kaleidoscope-code/payledger/pkg/logger"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
	"github.com/Kaleidoscope-code/payledger/pkg/snowflake"
)

const (
	EventTypeOrderPaid     = "order.paid"
	EventTypeOrderRefunded = "order.refunded"
)

type OrderEventPayload struct {
	EventID     string `json:"event_id"`
	EventType   string `json:"event_type"`
	OrderNo     string `json:"order_no"`
	UserID      int64  `json:"user_id"`
	PlanCode    string `json:"plan_code"`
	AmountCents int64  `json:"amount_cents"`
	Days        int    `json:"days"`
	OccurredAt  int64  `json:"occurred_at"`
}

type OrderService struct {
	orders     *repo.OrderRepo
	ledger     grpcclient.LedgerClient
	acctCache  *cache.AccountCache
	distLock   *cache.DistributedLock
	gateway    PaymentGateway
	idGen      *snowflake.Generator
	metrics    *metrics.Registry
	kafkaTopic string
	orderTTL   time.Duration
	log        *slog.Logger
}

func NewOrderService(
	orders *repo.OrderRepo,
	ledger grpcclient.LedgerClient,
	acctCache *cache.AccountCache,
	distLock *cache.DistributedLock,
	gateway PaymentGateway,
	idGen *snowflake.Generator,
	m *metrics.Registry,
	kafkaTopic string,
	orderTTL time.Duration,
	log *slog.Logger,
) *OrderService {
	if orderTTL <= 0 {
		orderTTL = 15 * time.Minute
	}
	if kafkaTopic == "" {
		kafkaTopic = "payledger.order.events"
	}
	if idGen == nil {
		idGen, _ = snowflake.New(1)
	}
	return &OrderService{
		orders:     orders,
		ledger:     ledger,
		acctCache:  acctCache,
		distLock:   distLock,
		gateway:    gateway,
		idGen:      idGen,
		metrics:    m,
		kafkaTopic: kafkaTopic,
		orderTTL:   orderTTL,
		log:        log,
	}
}

func (s *OrderService) GetAccountSummary(ctx context.Context, userID int64) (*cache.AccountSummary, error) {
	return s.acctCache.GetOrLoad(ctx, userID, func(c context.Context) (*cache.AccountSummary, error) {
		resp, err := s.ledger.GetAccount(c, userID)
		if err != nil {
			return nil, err
		}
		return &cache.AccountSummary{
			AccountID:      resp.GetAccountId(),
			UserID:         resp.GetUserId(),
			AvailableCents: resp.GetAvailableCents(),
			FrozenCents:    resp.GetFrozenCents(),
			Currency:       resp.GetCurrency(),
			Version:        resp.GetVersion(),
		}, nil
	})
}

func (s *OrderService) AuditTrialBalance(ctx context.Context, userID int64) (*ledgerv1.AuditTrialBalanceResponse, error) {
	return s.ledger.AuditTrialBalance(ctx, userID)
}

func (s *OrderService) TopUp(ctx context.Context, userID int64, bizNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	if amountCents <= 0 {
		return nil, errcode.ErrInvalidParam.WithMessage("amount_cents must be positive")
	}
	if bizNo == "" {
		bizNo = s.idGen.NextString("TOPUP")
	}
	resp, err := s.ledger.TopUp(ctx, userID, bizNo, amountCents, remark)
	if err != nil {
		return nil, err
	}
	s.acctCache.Invalidate(ctx, userID)
	return resp, nil
}

func (s *OrderService) ListLedgerEntries(ctx context.Context, userID, cursorCreatedAtNano, cursorID int64, limit int32) (*ledgerv1.ListLedgerEntriesResponse, error) {
	return s.ledger.ListLedgerEntries(ctx, userID, cursorCreatedAtNano, cursorID, limit)
}

func (s *OrderService) ListBenefits(ctx context.Context, userID int64) ([]model.UserBenefit, error) {
	return s.orders.ListBenefitsByUserID(ctx, userID)
}

func isDefiniteBusinessRejection(err error) bool {
	appErr := errcode.AsAppError(err)
	switch appErr.Code {
	case errcode.ErrInsufficientFunds.Code,
		errcode.ErrInvalidParam.Code,
		errcode.ErrNotFound.Code,
		errcode.ErrInvalidTransition.Code:
		return true
	default:
		return false
	}
}

// CreateOrder executes idempotent order creation + gRPC balance freeze + state transition to PAYING.
// Recovery guarantees:
//   - If Freeze fails with an UNCERTAIN error (timeout/transport), the order stays in CREATED instead of closing,
//     so either an idempotent client retry or the expire reconciler inspects LedgerHold and prevents leaked freezes.
//   - If Freeze fails with a DEFINITE business error (e.g. ErrInsufficientFunds), the order closes cleanly.
func (s *OrderService) CreateOrder(ctx context.Context, userID int64, idempotencyKey, planCode string) (*model.Order, bool, error) {
	if idempotencyKey == "" {
		return nil, false, errcode.ErrInvalidParam.WithMessage("Idempotency-Key header is required")
	}
	plan, ok := model.Catalog[planCode]
	if !ok {
		return nil, false, errcode.ErrInvalidParam.WithMessage("unknown plan_code: " + planCode)
	}

	now := time.Now().UTC()
	draft := &model.Order{
		OrderNo:        s.idGen.NextString("ORD"),
		UserID:         userID,
		IdempotencyKey: idempotencyKey,
		PlanCode:       plan.Code,
		AmountCents:    plan.AmountCents,
		Status:         model.OrderStatusCreated,
		PayChannel:     "BALANCE_MOCKGW",
		ExpireAt:       now.Add(s.orderTTL),
		Version:        1,
	}

	order, created, err := s.orders.CreateIdempotent(ctx, draft)
	if err != nil {
		return nil, false, err
	}

	// If an existing order already moved past CREATED, return it idempotently.
	if !created && order.Status != model.OrderStatusCreated {
		return order, false, nil
	}

	// Freeze balance via ledger-rpc (idempotent by order.OrderNo; also safely resumes CREATED orders after timeout).
	if _, err := s.ledger.Freeze(ctx, userID, order.OrderNo, order.AmountCents, "freeze for "+plan.Code); err != nil {
		if isDefiniteBusinessRejection(err) {
			closedAt := time.Now().UTC()
			_ = s.orders.TransitionStatus(ctx, order.OrderNo, model.OrderStatusCreated, model.OrderStatusClosed, order.Version, map[string]any{
				"closed_at": &closedAt,
			}, nil)
		} else {
			// Ledger mutation may have committed before the RPC timeout; defensively evict cached balance.
			s.acctCache.Invalidate(ctx, userID)
		}
		// On uncertain RPC failure/timeout, leave order in CREATED for safe retry or expire reconciliation!
		return nil, false, err
	}
	s.acctCache.Invalidate(ctx, userID)

	if err := s.orders.TransitionStatus(ctx, order.OrderNo, model.OrderStatusCreated, model.OrderStatusPaying, order.Version, nil, nil); err != nil {
		latest, qErr := s.orders.GetByOrderNo(ctx, order.OrderNo)
		if qErr == nil && latest.Status != model.OrderStatusCreated {
			return latest, created, nil
		}
		return nil, false, err
	}
	order.Status = model.OrderStatusPaying
	order.Version++
	if created && s.metrics != nil {
		s.metrics.OrdersCreatedTotal.Add(1)
	}
	return order, created, nil
}

func (s *OrderService) GetOrder(ctx context.Context, userID int64, role, orderNo string) (*model.Order, error) {
	order, err := s.orders.GetByOrderNo(ctx, orderNo)
	if err != nil {
		return nil, err
	}
	if role != model.RoleAdmin && order.UserID != userID {
		return nil, errcode.ErrForbidden.WithMessage("cannot access another user's order")
	}
	return order, nil
}

type PaymentCallbackInput struct {
	OrderNo     string `json:"order_no"`
	GatewayTxID string `json:"gateway_tx_id"`
	Status      string `json:"status"` // PAID | FAILED
	AmountCents int64  `json:"amount_cents"`
}

type CallbackOutcome struct {
	OrderNo      string            `json:"order_no"`
	OrderStatus  model.OrderStatus `json:"order_status"`
	DuplicateHit bool              `json:"duplicate_hit"`
	OutOfOrder   bool              `json:"out_of_order"`
}

// HandlePaymentCallback safely handles duplicate, concurrent, and out-of-order callbacks.
// Per-order LedgerHold guarantees strict mutual exclusion between ConfirmCapture and ReleaseFreeze.
func (s *OrderService) HandlePaymentCallback(ctx context.Context, in PaymentCallbackInput) (*CallbackOutcome, error) {
	reqLog := logger.WithContext(s.log, ctx)
	if in.OrderNo == "" || in.Status == "" {
		return nil, errcode.ErrInvalidParam.WithMessage("order_no and status are required")
	}

	order, err := s.orders.GetByOrderNo(ctx, in.OrderNo)
	if err != nil {
		return nil, err
	}

	if order.Status == model.OrderStatusPaid && in.Status == "PAID" {
		return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: order.Status, DuplicateHit: true}, nil
	}
	if order.Status == model.OrderStatusClosed && in.Status == "PAID" {
		reqLog.Warn("out-of-order PAID callback received for CLOSED order",
			"order_no", order.OrderNo, "gateway_tx_id", in.GatewayTxID)
		return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: order.Status, OutOfOrder: true}, nil
	}
	if order.Status.IsTerminal() {
		return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: order.Status, DuplicateHit: true}, nil
	}

	if in.Status == "FAILED" {
		return s.handleFailedCallback(ctx, order, in.GatewayTxID)
	}
	if in.Status != "PAID" {
		return nil, errcode.ErrInvalidParam.WithMessage("unsupported callback status: " + in.Status)
	}
	if in.AmountCents > 0 && in.AmountCents != order.AmountCents {
		return nil, errcode.ErrInvalidParam.WithMessage("callback amount mismatch")
	}

	// Capture per-order hold on ledger-rpc (mutually exclusive with ReleaseFreeze).
	if _, err := s.ledger.ConfirmCapture(ctx, order.UserID, order.OrderNo, order.AmountCents, "capture paid order"); err != nil {
		// Check if ReleaseFreeze won a concurrent race on this order.
		if hold, hErr := s.ledger.GetOrderHold(ctx, order.OrderNo); hErr == nil && hold.GetStatus() == string(model.HoldStatusReleased) {
			_ = s.finalizeOrderClosed(ctx, order.OrderNo, in.GatewayTxID, time.Now().UTC())
			return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: model.OrderStatusClosed, OutOfOrder: true}, nil
		}
		return nil, err
	}
	s.acctCache.Invalidate(ctx, order.UserID)

	if err := s.finalizeOrderPaid(ctx, order.OrderNo, in.GatewayTxID); err != nil {
		latest, qErr := s.orders.GetByOrderNo(ctx, order.OrderNo)
		if qErr == nil && latest.Status == model.OrderStatusPaid {
			return &CallbackOutcome{OrderNo: latest.OrderNo, OrderStatus: latest.Status, DuplicateHit: true}, nil
		}
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.OrdersPaidTotal.Add(1)
	}
	return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: model.OrderStatusPaid}, nil
}

func (s *OrderService) handleFailedCallback(ctx context.Context, order *model.Order, gwTxID string) (*CallbackOutcome, error) {
	if _, err := s.ledger.ReleaseFreeze(ctx, order.UserID, order.OrderNo, order.AmountCents, "release on failed payment"); err != nil {
		if hold, hErr := s.ledger.GetOrderHold(ctx, order.OrderNo); hErr == nil && hold.GetStatus() == string(model.HoldStatusCaptured) {
			_ = s.finalizeOrderPaid(ctx, order.OrderNo, gwTxID)
			return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: model.OrderStatusPaid, OutOfOrder: true}, nil
		}
		if errcode.AsAppError(err).Code != errcode.ErrNotFound.Code {
			return nil, err
		}
	}
	s.acctCache.Invalidate(ctx, order.UserID)
	if err := s.finalizeOrderClosed(ctx, order.OrderNo, gwTxID, time.Now().UTC()); err != nil {
		latest, qErr := s.orders.GetByOrderNo(ctx, order.OrderNo)
		if qErr == nil && latest.Status == model.OrderStatusClosed {
			return &CallbackOutcome{OrderNo: latest.OrderNo, OrderStatus: latest.Status, DuplicateHit: true}, nil
		}
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.OrdersClosedTotal.Add(1)
	}
	return &CallbackOutcome{OrderNo: order.OrderNo, OrderStatus: model.OrderStatusClosed}, nil
}

func (s *OrderService) finalizeOrderPaid(ctx context.Context, orderNo, gwTxID string) error {
	order, err := s.orders.GetByOrderNo(ctx, orderNo)
	if err != nil {
		return err
	}
	if order.Status == model.OrderStatusPaid {
		return nil
	}
	// If order was still CREATED (e.g., freeze committed before CREATED->PAYING update), advance to PAYING first.
	if order.Status == model.OrderStatusCreated {
		if err := s.orders.TransitionStatus(ctx, order.OrderNo, model.OrderStatusCreated, model.OrderStatusPaying, order.Version, nil, nil); err != nil {
			order, err = s.orders.GetByOrderNo(ctx, orderNo)
			if err != nil {
				return err
			}
			if order.Status == model.OrderStatusPaid {
				return nil
			}
		} else {
			order.Status = model.OrderStatusPaying
			order.Version++
		}
	}

	plan := model.Catalog[order.PlanCode]
	now := time.Now().UTC()
	eventID := "EVT-PAID-" + order.OrderNo
	payloadBytes, _ := json.Marshal(OrderEventPayload{
		EventID:     eventID,
		EventType:   EventTypeOrderPaid,
		OrderNo:     order.OrderNo,
		UserID:      order.UserID,
		PlanCode:    order.PlanCode,
		AmountCents: order.AmountCents,
		Days:        plan.Days,
		OccurredAt:  now.Unix(),
	})
	outbox := &model.OutboxEvent{
		EventID:     eventID,
		Topic:       s.kafkaTopic,
		AggregateID: order.OrderNo,
		EventType:   EventTypeOrderPaid,
		Payload:     string(payloadBytes),
		Status:      model.OutboxPending,
		NextRetryAt: now,
	}

	extra := map[string]any{"paid_at": &now}
	if gwTxID != "" {
		extra["gateway_tx_id"] = gwTxID
	}
	return s.orders.TransitionStatus(ctx, order.OrderNo, order.Status, model.OrderStatusPaid, order.Version, extra, outbox)
}

func (s *OrderService) finalizeOrderClosed(ctx context.Context, orderNo, gwTxID string, closedAt time.Time) error {
	order, err := s.orders.GetByOrderNo(ctx, orderNo)
	if err != nil {
		return err
	}
	if order.Status == model.OrderStatusClosed {
		return nil
	}
	extra := map[string]any{"closed_at": &closedAt}
	if gwTxID != "" {
		extra["gateway_tx_id"] = gwTxID
	}
	return s.orders.TransitionStatus(ctx, order.OrderNo, order.Status, model.OrderStatusClosed, order.Version, extra, nil)
}

// RefundOrder safely handles initial refund AND recovery when a previous attempt left the order in REFUNDING.
func (s *OrderService) RefundOrder(ctx context.Context, userID int64, role, orderNo string) (*model.Order, error) {
	order, err := s.GetOrder(ctx, userID, role, orderNo)
	if err != nil {
		return nil, err
	}
	if order.Status == model.OrderStatusRefunded {
		return order, nil
	}
	if order.Status != model.OrderStatusPaid && order.Status != model.OrderStatusRefunding {
		return nil, errcode.ErrInvalidTransition.WithMessage("only PAID or recovering REFUNDING orders can be refunded")
	}

	if order.Status == model.OrderStatusPaid {
		if err := s.orders.TransitionStatus(ctx, order.OrderNo, model.OrderStatusPaid, model.OrderStatusRefunding, order.Version, nil, nil); err != nil {
			return nil, err
		}
		order.Status = model.OrderStatusRefunding
		order.Version++
	}

	// Idempotent ledger refund: safely resumes if previous attempt succeeded on ledger before order DB update failed.
	if _, err := s.ledger.RefundCaptured(ctx, order.UserID, order.OrderNo, order.AmountCents, "order refund"); err != nil {
		if isDefiniteBusinessRejection(err) {
			_ = s.orders.TransitionStatus(ctx, order.OrderNo, model.OrderStatusRefunding, model.OrderStatusPaid, order.Version, nil, nil)
		} else {
			s.acctCache.Invalidate(ctx, order.UserID)
		}
		// On uncertain RPC timeout, leave in REFUNDING so retry or ReconcileStuckRefunding converges safely.
		return nil, err
	}
	s.acctCache.Invalidate(ctx, order.UserID)

	if err := s.finalizeOrderRefunded(ctx, order); err != nil {
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.OrdersRefundedTotal.Add(1)
	}
	return order, nil
}

func (s *OrderService) finalizeOrderRefunded(ctx context.Context, order *model.Order) error {
	now := time.Now().UTC()
	plan := model.Catalog[order.PlanCode]
	eventID := "EVT-REFUND-" + order.OrderNo
	payloadBytes, _ := json.Marshal(OrderEventPayload{
		EventID:     eventID,
		EventType:   EventTypeOrderRefunded,
		OrderNo:     order.OrderNo,
		UserID:      order.UserID,
		PlanCode:    order.PlanCode,
		AmountCents: order.AmountCents,
		Days:        plan.Days,
		OccurredAt:  now.Unix(),
	})
	outbox := &model.OutboxEvent{
		EventID:     eventID,
		Topic:       s.kafkaTopic,
		AggregateID: order.OrderNo,
		EventType:   EventTypeOrderRefunded,
		Payload:     string(payloadBytes),
		Status:      model.OutboxPending,
		NextRetryAt: now,
	}

	if err := s.orders.TransitionStatus(ctx, order.OrderNo, model.OrderStatusRefunding, model.OrderStatusRefunded, order.Version, nil, outbox); err != nil {
		latest, qErr := s.orders.GetByOrderNo(ctx, order.OrderNo)
		if qErr == nil && latest.Status == model.OrderStatusRefunded {
			*order = *latest
			return nil
		}
		return err
	}
	order.Status = model.OrderStatusRefunded
	order.Version++
	return nil
}

// ReconcileExpiredOrders safely reconciles expired CREATED/PAYING orders AND stuck REFUNDING orders.
//   - If gateway is transiently unreachable (gErr != nil), SKIPS closing (never closes on unknown gateway state!).
//   - Inspects authoritative LedgerHold state to handle committed-freeze timeouts and capture/release races cleanly.
func (s *OrderService) ReconcileExpiredOrders(ctx context.Context, now time.Time) (int, error) {
	if s.distLock != nil {
		unlock, acquired := s.distLock.TryLock(ctx, "expire-scanner", 10*time.Second)
		if !acquired {
			return 0, nil
		}
		defer unlock()
	}

	processed := 0
	expired, err := s.orders.ListExpiredUnpaid(ctx, now, 50)
	if err != nil {
		return 0, err
	}

	for _, o := range expired {
		// 1. Active gateway reconciliation. NEVER close if gateway query errors!
		if s.gateway != nil {
			st, gErr := s.gateway.QueryOrder(ctx, o.OrderNo)
			if gErr != nil {
				s.log.Warn("gateway unreachable during expiration reconcile, deferring close",
					"order_no", o.OrderNo, "err", gErr)
				continue
			}
			if st != nil && st.Status == "PAID" {
				if _, cErr := s.HandlePaymentCallback(ctx, PaymentCallbackInput{
					OrderNo:     o.OrderNo,
					GatewayTxID: st.GatewayTxID,
					Status:      "PAID",
					AmountCents: o.AmountCents,
				}); cErr == nil {
					processed++
				}
				continue
			}
		}

		// 2. Inspect authoritative LedgerHold state (also catches CREATED orders whose Freeze committed before timeout!).
		hold, hErr := s.ledger.GetOrderHold(ctx, o.OrderNo)
		if hErr != nil {
			s.log.Warn("ledger hold query failed during expiration reconcile, deferring",
				"order_no", o.OrderNo, "err", hErr)
			continue
		}

		switch model.HoldStatus(hold.GetStatus()) {
		case model.HoldStatusCaptured:
			// Callback already captured this hold on ledger -> converge order to PAID instead of closing!
			if err := s.finalizeOrderPaid(ctx, o.OrderNo, o.GatewayTxID); err == nil {
				processed++
			}
			continue

		case model.HoldStatusHeld:
			if _, rErr := s.ledger.ReleaseFreeze(ctx, o.UserID, o.OrderNo, o.AmountCents, "release on timeout close"); rErr != nil {
				// If ConfirmCapture won a concurrent race, converge to PAID.
				if latestHold, lhErr := s.ledger.GetOrderHold(ctx, o.OrderNo); lhErr == nil && latestHold.GetStatus() == string(model.HoldStatusCaptured) {
					if err := s.finalizeOrderPaid(ctx, o.OrderNo, o.GatewayTxID); err == nil {
						processed++
					}
					continue
				}
				s.log.Error("release freeze on timeout failed", "order_no", o.OrderNo, "err", rErr)
				continue
			}
			s.acctCache.Invalidate(ctx, o.UserID)
		}

		if tErr := s.finalizeOrderClosed(ctx, o.OrderNo, "", now.UTC()); tErr != nil {
			s.log.Warn("close expired order skipped due to concurrent update", "order_no", o.OrderNo, "err", tErr)
			continue
		}
		if s.metrics != nil {
			s.metrics.OrdersClosedTotal.Add(1)
		}
		processed++
	}

	// 3. Recover orders stuck in REFUNDING (e.g., ledger refund succeeded before DB update failed).
	stuck, err := s.orders.ListStuckRefunding(ctx, now, 50)
	if err == nil {
		for i := range stuck {
			ord := stuck[i]
			hold, hErr := s.ledger.GetOrderHold(ctx, ord.OrderNo)
			if hErr != nil {
				continue
			}
			switch model.HoldStatus(hold.GetStatus()) {
			case model.HoldStatusRefunded:
				if err := s.finalizeOrderRefunded(ctx, &ord); err == nil {
					processed++
				}
			case model.HoldStatusCaptured:
				if _, rErr := s.ledger.RefundCaptured(ctx, ord.UserID, ord.OrderNo, ord.AmountCents, "recover stuck refund"); rErr == nil {
					s.acctCache.Invalidate(ctx, ord.UserID)
					if err := s.finalizeOrderRefunded(ctx, &ord); err == nil {
						processed++
					}
				}
			}
		}
	}

	return processed, nil
}

type BatchReconSummary struct {
	BatchID            string                            `json:"batch_id"`
	CheckedGatewayRows int                               `json:"checked_gateway_rows"`
	Matched            int                               `json:"matched"`
	AutoHealed         int                               `json:"auto_healed"`
	Discrepancies      []model.ReconciliationDiscrepancy `json:"discrepancies"`
}

// RunBatchReconciliation compares third-party gateway settlements against local orders and optionally auto-heals missed callbacks.
func (s *OrderService) RunBatchReconciliation(ctx context.Context, autoHeal bool) (*BatchReconSummary, error) {
	if s.gateway == nil {
		return nil, errcode.ErrInvalidParam.WithMessage("payment gateway not configured")
	}
	gwRows, err := s.gateway.ListSettlements(ctx)
	if err != nil {
		return nil, errcode.ErrUpstreamTimeout.WithCause(err)
	}

	batchID := s.idGen.NextString("RECON")
	summary := &BatchReconSummary{
		BatchID:            batchID,
		CheckedGatewayRows: len(gwRows),
	}

	gwPaidMap := make(map[string]GatewayStatus, len(gwRows))
	orderNos := make([]string, 0, len(gwRows))
	for _, r := range gwRows {
		if r.Status == "PAID" {
			gwPaidMap[r.OrderNo] = r
			orderNos = append(orderNos, r.OrderNo)
		}
	}

	localList, err := s.orders.ListOrdersByNos(ctx, orderNos)
	if err != nil {
		return nil, err
	}
	localMap := make(map[string]model.Order, len(localList))
	for _, o := range localList {
		localMap[o.OrderNo] = o
	}

	for orderNo, gw := range gwPaidMap {
		local, exists := localMap[orderNo]
		if !exists {
			d := model.ReconciliationDiscrepancy{
				BatchID:       batchID,
				OrderNo:       orderNo,
				Kind:          "MISSING_LOCAL_ORDER",
				GatewayStatus: gw.Status,
				GatewayCents:  gw.AmountCents,
				Note:          "order paid on gateway but absent locally",
			}
			_ = s.orders.SaveReconciliationDiscrepancy(ctx, &d)
			summary.Discrepancies = append(summary.Discrepancies, d)
			if s.metrics != nil {
				s.metrics.ReconDiscrepancies.Add(1)
			}
			continue
		}

		if gw.AmountCents > 0 && gw.AmountCents != local.AmountCents {
			d := model.ReconciliationDiscrepancy{
				BatchID:       batchID,
				OrderNo:       orderNo,
				Kind:          "AMOUNT_MISMATCH",
				GatewayStatus: gw.Status,
				LocalStatus:   string(local.Status),
				GatewayCents:  gw.AmountCents,
				LocalCents:    local.AmountCents,
				Note:          "settlement amount differs from local order",
			}
			_ = s.orders.SaveReconciliationDiscrepancy(ctx, &d)
			summary.Discrepancies = append(summary.Discrepancies, d)
			if s.metrics != nil {
				s.metrics.ReconDiscrepancies.Add(1)
			}
			continue
		}

		if local.Status == model.OrderStatusPaid || local.Status == model.OrderStatusRefunded {
			summary.Matched++
			continue
		}

		healed := false
		if autoHeal && (local.Status == model.OrderStatusPaying || local.Status == model.OrderStatusCreated) {
			if _, cErr := s.HandlePaymentCallback(ctx, PaymentCallbackInput{
				OrderNo:     orderNo,
				GatewayTxID: gw.GatewayTxID,
				Status:      "PAID",
				AmountCents: local.AmountCents,
			}); cErr == nil {
				healed = true
				summary.AutoHealed++
			}
		}

		d := model.ReconciliationDiscrepancy{
			BatchID:       batchID,
			OrderNo:       orderNo,
			Kind:          "MISSING_LOCAL_PAID",
			GatewayStatus: gw.Status,
			LocalStatus:   string(local.Status),
			GatewayCents:  gw.AmountCents,
			LocalCents:    local.AmountCents,
			AutoHealed:    healed,
			Note:          "gateway settled PAID while local order not yet PAID",
		}
		_ = s.orders.SaveReconciliationDiscrepancy(ctx, &d)
		summary.Discrepancies = append(summary.Discrepancies, d)
		if s.metrics != nil {
			s.metrics.ReconDiscrepancies.Add(1)
		}
	}

	return summary, nil
}

func (s *OrderService) RunExpireScanner(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n, err := s.ReconcileExpiredOrders(ctx, time.Now().UTC()); err != nil {
				s.log.Error("expire scanner failed", "err", err)
			} else if n > 0 {
				s.log.Info(fmt.Sprintf("reconciled %d expired/stuck orders", n))
			}
		}
	}
}
