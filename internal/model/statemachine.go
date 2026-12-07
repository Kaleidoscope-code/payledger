package model

type OrderStatus string

const (
	OrderStatusCreated   OrderStatus = "CREATED"
	OrderStatusPaying    OrderStatus = "PAYING"
	OrderStatusPaid      OrderStatus = "PAID"
	OrderStatusClosed    OrderStatus = "CLOSED"
	OrderStatusRefunding OrderStatus = "REFUNDING"
	OrderStatusRefunded  OrderStatus = "REFUNDED"
)

var allowedTransitions = map[OrderStatus]map[OrderStatus]bool{
	OrderStatusCreated: {
		OrderStatusPaying: true,
		OrderStatusClosed: true,
	},
	OrderStatusPaying: {
		OrderStatusPaid:   true,
		OrderStatusClosed: true,
	},
	OrderStatusPaid: {
		OrderStatusRefunding: true,
	},
	OrderStatusRefunding: {
		OrderStatusRefunded: true,
		OrderStatusPaid:     true, // rollback if refund fails
	},
	OrderStatusClosed:   {},
	OrderStatusRefunded: {},
}

// CanTransition returns true iff moving from -> to is permitted by the order state machine.
func CanTransition(from, to OrderStatus) bool {
	next, ok := allowedTransitions[from]
	if !ok {
		return false
	}
	return next[to]
}

// IsTerminal reports whether the order status is final.
func (s OrderStatus) IsTerminal() bool {
	return s == OrderStatusClosed || s == OrderStatusRefunded
}
