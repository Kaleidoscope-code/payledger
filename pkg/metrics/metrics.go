package metrics

import (
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
)

type Registry struct {
	HTTPRequestsTotal    atomic.Int64
	OrdersCreatedTotal   atomic.Int64
	OrdersPaidTotal      atomic.Int64
	OrdersClosedTotal    atomic.Int64
	OrdersRefundedTotal  atomic.Int64
	OutboxPublishedTotal atomic.Int64
	OutboxFailedTotal    atomic.Int64
	BenefitsGrantedTotal atomic.Int64
	BenefitsRevokedTotal atomic.Int64
	ReconDiscrepancies   atomic.Int64
}

func New() *Registry { return &Registry{} }

func (r *Registry) PrometheusText() string {
	var b strings.Builder
	w := func(name, help string, v int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	w("payledger_http_requests_total", "Total HTTP requests handled", r.HTTPRequestsTotal.Load())
	w("payledger_orders_created_total", "Total orders created", r.OrdersCreatedTotal.Load())
	w("payledger_orders_paid_total", "Total orders paid", r.OrdersPaidTotal.Load())
	w("payledger_orders_closed_total", "Total orders closed", r.OrdersClosedTotal.Load())
	w("payledger_orders_refunded_total", "Total orders refunded", r.OrdersRefundedTotal.Load())
	w("payledger_outbox_published_total", "Total outbox events published", r.OutboxPublishedTotal.Load())
	w("payledger_outbox_failed_total", "Total outbox publish failures", r.OutboxFailedTotal.Load())
	w("payledger_benefits_granted_total", "Total user benefits granted", r.BenefitsGrantedTotal.Load())
	w("payledger_benefits_revoked_total", "Total user benefits revoked on refund", r.BenefitsRevokedTotal.Load())
	w("payledger_recon_discrepancies_total", "Total reconciliation discrepancies detected", r.ReconDiscrepancies.Load())
	w("payledger_goroutines", "Active goroutines", int64(runtime.NumGoroutine()))
	return b.String()
}
