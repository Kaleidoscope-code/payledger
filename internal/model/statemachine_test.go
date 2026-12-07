package model

import "testing"

func TestOrderStateMachine(t *testing.T) {
	tests := []struct {
		name string
		from OrderStatus
		to   OrderStatus
		want bool
	}{
		{"created_to_paying", OrderStatusCreated, OrderStatusPaying, true},
		{"created_to_closed", OrderStatusCreated, OrderStatusClosed, true},
		{"created_to_paid_forbidden", OrderStatusCreated, OrderStatusPaid, false},
		{"paying_to_paid", OrderStatusPaying, OrderStatusPaid, true},
		{"paying_to_closed", OrderStatusPaying, OrderStatusClosed, true},
		{"paying_to_refunded_forbidden", OrderStatusPaying, OrderStatusRefunded, false},
		{"paid_to_refunding", OrderStatusPaid, OrderStatusRefunding, true},
		{"paid_to_closed_forbidden", OrderStatusPaid, OrderStatusClosed, false},
		{"refunding_to_refunded", OrderStatusRefunding, OrderStatusRefunded, true},
		{"refunding_rollback_to_paid", OrderStatusRefunding, OrderStatusPaid, true},
		{"closed_cannot_resurrect_paid", OrderStatusClosed, OrderStatusPaid, false},
		{"refunded_is_terminal", OrderStatusRefunded, OrderStatusPaid, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := CanTransition(tc.from, tc.to); got != tc.want {
				t.Fatalf("CanTransition(%s -> %s) = %v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}
