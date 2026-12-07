package model

import "time"

const (
	RoleUser  = "user"
	RoleAdmin = "admin"
)

type LedgerEntryType string

const (
	EntryTypeTopUp   LedgerEntryType = "TOPUP"
	EntryTypeFreeze  LedgerEntryType = "FREEZE"
	EntryTypeCapture LedgerEntryType = "CAPTURE"
	EntryTypeRelease LedgerEntryType = "RELEASE"
	EntryTypeRefund  LedgerEntryType = "REFUND"
)

type HoldStatus string

const (
	HoldStatusNone     HoldStatus = "NONE"
	HoldStatusHeld     HoldStatus = "HELD"
	HoldStatusCaptured HoldStatus = "CAPTURED"
	HoldStatusReleased HoldStatus = "RELEASED"
	HoldStatusRefunded HoldStatus = "REFUNDED"
)

type OutboxStatus string

const (
	OutboxPending   OutboxStatus = "PENDING"
	OutboxPublished OutboxStatus = "PUBLISHED"
	OutboxDead      OutboxStatus = "DEAD"
)

const (
	BenefitStatusActive  = "ACTIVE"
	BenefitStatusRevoked = "REVOKED"
)

type Plan struct {
	Code        string
	Name        string
	AmountCents int64
	Days        int
}

var Catalog = map[string]Plan{
	"PRO_MONTHLY":   {Code: "PRO_MONTHLY", Name: "Pro Monthly Membership", AmountCents: 2900, Days: 30},
	"PRO_QUARTERLY": {Code: "PRO_QUARTERLY", Name: "Pro Quarterly Membership", AmountCents: 7900, Days: 90},
	"PRO_YEARLY":    {Code: "PRO_YEARLY", Name: "Pro Yearly Membership", AmountCents: 26900, Days: 365},
}

type User struct {
	ID           int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	Username     string    `gorm:"size:64;uniqueIndex;not null" json:"username"`
	PasswordHash string    `gorm:"size:128;not null" json:"-"`
	Role         string    `gorm:"size:16;not null;default:user" json:"role"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type Account struct {
	ID             int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	UserID         int64     `gorm:"uniqueIndex;not null" json:"user_id"`
	AvailableCents int64     `gorm:"not null;default:0" json:"available_cents"`
	FrozenCents    int64     `gorm:"not null;default:0" json:"frozen_cents"`
	Currency       string    `gorm:"size:8;not null;default:CNY" json:"currency"`
	Version        int64     `gorm:"not null;default:1" json:"version"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// LedgerHold enforces strict per-order mutual exclusion between CAPTURE and RELEASE
// inside the ledger database transaction, isolating sibling holds on the same account.
type LedgerHold struct {
	ID          int64      `gorm:"primaryKey;autoIncrement" json:"id"`
	BizOrderNo  string     `gorm:"size:64;uniqueIndex;not null" json:"biz_order_no"`
	AccountID   int64      `gorm:"not null;index" json:"account_id"`
	UserID      int64      `gorm:"not null;index" json:"user_id"`
	AmountCents int64      `gorm:"not null" json:"amount_cents"`
	Status      HoldStatus `gorm:"size:24;not null;index" json:"status"`
	Version     int64      `gorm:"not null;default:1" json:"version"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

type Order struct {
	ID             int64       `gorm:"primaryKey;autoIncrement" json:"id"`
	OrderNo        string      `gorm:"size:64;uniqueIndex;not null" json:"order_no"`
	UserID         int64       `gorm:"not null;uniqueIndex:uk_user_idem,priority:1;index:idx_user_status" json:"user_id"`
	IdempotencyKey string      `gorm:"size:128;not null;uniqueIndex:uk_user_idem,priority:2" json:"idempotency_key"`
	PlanCode       string      `gorm:"size:32;not null" json:"plan_code"`
	AmountCents    int64       `gorm:"not null" json:"amount_cents"`
	Status         OrderStatus `gorm:"size:24;not null;index:idx_user_status;index:idx_status_expire,priority:1" json:"status"`
	PayChannel     string      `gorm:"size:32;not null;default:BALANCE_MOCKGW" json:"pay_channel"`
	GatewayTxID    string      `gorm:"size:64" json:"gateway_tx_id,omitempty"`
	ExpireAt       time.Time   `gorm:"not null;index:idx_status_expire,priority:2" json:"expire_at"`
	PaidAt         *time.Time  `json:"paid_at,omitempty"`
	ClosedAt       *time.Time  `json:"closed_at,omitempty"`
	Version        int64       `gorm:"not null;default:1" json:"version"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
}

type LedgerEntry struct {
	ID             int64           `gorm:"primaryKey;autoIncrement;index:idx_acct_created_id,priority:3" json:"id"`
	AccountID      int64           `gorm:"not null;index:idx_acct_created_id,priority:1" json:"account_id"`
	UserID         int64           `gorm:"not null;index:idx_ledger_user_id" json:"user_id"`
	BizOrderNo     string          `gorm:"size:64;not null;uniqueIndex:uk_biz_entry,priority:1" json:"biz_order_no"`
	EntryType      LedgerEntryType `gorm:"size:16;not null;uniqueIndex:uk_biz_entry,priority:2" json:"entry_type"`
	DeltaAvailable int64           `gorm:"not null" json:"delta_available"`
	DeltaFrozen    int64           `gorm:"not null" json:"delta_frozen"`
	BalanceAfter   int64           `gorm:"not null" json:"balance_after"`
	FrozenAfter    int64           `gorm:"not null" json:"frozen_after"`
	Remark         string          `gorm:"size:255" json:"remark"`
	CreatedAt      time.Time       `gorm:"not null;index:idx_acct_created_id,priority:2" json:"created_at"`
}

type OutboxEvent struct {
	ID          int64        `gorm:"primaryKey;autoIncrement" json:"id"`
	EventID     string       `gorm:"size:64;uniqueIndex;not null" json:"event_id"`
	Topic       string       `gorm:"size:128;not null" json:"topic"`
	AggregateID string       `gorm:"size:64;not null;index" json:"aggregate_id"`
	EventType   string       `gorm:"size:64;not null" json:"event_type"`
	Payload     string       `gorm:"type:text;not null" json:"payload"`
	Status      OutboxStatus `gorm:"size:16;not null;index:idx_outbox_poll,priority:1" json:"status"`
	RetryCount  int          `gorm:"not null;default:0" json:"retry_count"`
	NextRetryAt time.Time    `gorm:"not null;index:idx_outbox_poll,priority:2" json:"next_retry_at"`
	LastError   string       `gorm:"size:512" json:"last_error,omitempty"`
	CreatedAt   time.Time    `json:"created_at"`
	UpdatedAt   time.Time    `json:"updated_at"`
}

// UserBenefit uses unique OrderNo so duplicate/out-of-order Kafka events are strictly idempotent.
// If order.refunded arrives before order.paid, a REVOKED tombstone is persisted so late order.paid cannot activate it.
type UserBenefit struct {
	ID        int64      `gorm:"primaryKey;autoIncrement" json:"id"`
	UserID    int64      `gorm:"not null;index" json:"user_id"`
	OrderNo   string     `gorm:"size:64;uniqueIndex;not null" json:"order_no"`
	PlanCode  string     `gorm:"size:32;not null" json:"plan_code"`
	Days      int        `gorm:"not null" json:"days"`
	Status    string     `gorm:"size:24;not null;default:ACTIVE" json:"status"`
	GrantedAt *time.Time `json:"granted_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

// FailedConsumerEvent durably stores Kafka messages that exhausted in-partition retries before committing offset.
type FailedConsumerEvent struct {
	ID        int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	Topic     string    `gorm:"size:128;not null" json:"topic"`
	MsgKey    string    `gorm:"size:128;not null;index" json:"msg_key"`
	Payload   string    `gorm:"type:text;not null" json:"payload"`
	LastError string    `gorm:"size:512" json:"last_error"`
	Status    string    `gorm:"size:24;not null;default:PENDING" json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type ReconciliationDiscrepancy struct {
	ID             int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	BatchID        string    `gorm:"size:64;not null;index" json:"batch_id"`
	OrderNo        string    `gorm:"size:64;not null;index" json:"order_no"`
	Kind           string    `gorm:"size:32;not null" json:"kind"` // MISSING_LOCAL_PAID | LOCAL_ONLY_PAID | AMOUNT_MISMATCH
	GatewayStatus  string    `gorm:"size:24" json:"gateway_status"`
	LocalStatus    string    `gorm:"size:24" json:"local_status"`
	GatewayCents   int64     `json:"gateway_cents"`
	LocalCents     int64     `json:"local_cents"`
	AutoHealed     bool      `json:"auto_healed"`
	Note           string    `gorm:"size:255" json:"note"`
	CreatedAt      time.Time `json:"created_at"`
}
