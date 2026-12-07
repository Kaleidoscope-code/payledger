package grpcclient

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	ledgerv1 "github.com/Kaleidoscope-code/payledger/api/gen/ledger/v1"
	"github.com/Kaleidoscope-code/payledger/internal/grpcserver"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
	"github.com/Kaleidoscope-code/payledger/pkg/logger"
)

type LedgerClient interface {
	CreateAccount(ctx context.Context, userID int64, currency string, initialCents int64) (*ledgerv1.AccountResponse, error)
	GetAccount(ctx context.Context, userID int64) (*ledgerv1.AccountResponse, error)
	TopUp(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error)
	Freeze(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error)
	ConfirmCapture(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error)
	ReleaseFreeze(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error)
	RefundCaptured(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error)
	GetOrderHold(ctx context.Context, bizOrderNo string) (*ledgerv1.OrderHoldResponse, error)
	AuditTrialBalance(ctx context.Context, userID int64) (*ledgerv1.AuditTrialBalanceResponse, error)
	ListLedgerEntries(ctx context.Context, userID int64, cursorCreatedAtUnixNano, cursorID int64, limit int32) (*ledgerv1.ListLedgerEntriesResponse, error)
	Close() error
}

type Client struct {
	conn           *grpc.ClientConn
	stub           ledgerv1.LedgerServiceClient
	defaultTimeout time.Duration
}

func New(target string, internalToken string, defaultTimeout time.Duration, extraOpts ...grpc.DialOption) (*Client, error) {
	if defaultTimeout <= 0 {
		defaultTimeout = 3 * time.Second
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(unaryClientInterceptor(internalToken, defaultTimeout)),
	}
	opts = append(opts, extraOpts...)

	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{
		conn:           conn,
		stub:           ledgerv1.NewLedgerServiceClient(conn),
		defaultTimeout: defaultTimeout,
	}, nil
}

func unaryClientInterceptor(internalToken string, defaultTimeout time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
			defer cancel()
		}
		var pairs []string
		if tid := logger.TraceIDFromContext(ctx); tid != "" {
			pairs = append(pairs, grpcserver.TraceIDMetadataKey, tid)
		}
		if internalToken != "" {
			pairs = append(pairs, grpcserver.InternalTokenMetaKey, internalToken)
		}
		if len(pairs) > 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, pairs...)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *Client) CreateAccount(ctx context.Context, userID int64, currency string, initialCents int64) (*ledgerv1.AccountResponse, error) {
	resp, err := c.stub.CreateAccount(ctx, &ledgerv1.CreateAccountRequest{
		UserId: userID, Currency: currency, InitialCents: initialCents,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) GetAccount(ctx context.Context, userID int64) (*ledgerv1.AccountResponse, error) {
	resp, err := c.stub.GetAccount(ctx, &ledgerv1.GetAccountRequest{UserId: userID})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) TopUp(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	resp, err := c.stub.TopUp(ctx, &ledgerv1.TopUpRequest{
		UserId: userID, BizOrderNo: bizOrderNo, AmountCents: amountCents, Remark: remark,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) Freeze(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	resp, err := c.stub.Freeze(ctx, &ledgerv1.FreezeRequest{
		UserId: userID, BizOrderNo: bizOrderNo, AmountCents: amountCents, Remark: remark,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) ConfirmCapture(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	resp, err := c.stub.ConfirmCapture(ctx, &ledgerv1.CaptureRequest{
		UserId: userID, BizOrderNo: bizOrderNo, AmountCents: amountCents, Remark: remark,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) ReleaseFreeze(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	resp, err := c.stub.ReleaseFreeze(ctx, &ledgerv1.ReleaseRequest{
		UserId: userID, BizOrderNo: bizOrderNo, AmountCents: amountCents, Remark: remark,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) RefundCaptured(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	resp, err := c.stub.RefundCaptured(ctx, &ledgerv1.RefundRequest{
		UserId: userID, BizOrderNo: bizOrderNo, AmountCents: amountCents, Remark: remark,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) GetOrderHold(ctx context.Context, bizOrderNo string) (*ledgerv1.OrderHoldResponse, error) {
	resp, err := c.stub.GetOrderHold(ctx, &ledgerv1.GetOrderHoldRequest{BizOrderNo: bizOrderNo})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) AuditTrialBalance(ctx context.Context, userID int64) (*ledgerv1.AuditTrialBalanceResponse, error) {
	resp, err := c.stub.AuditTrialBalance(ctx, &ledgerv1.AuditTrialBalanceRequest{UserId: userID})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}

func (c *Client) ListLedgerEntries(ctx context.Context, userID int64, cursorCreatedAtUnixNano, cursorID int64, limit int32) (*ledgerv1.ListLedgerEntriesResponse, error) {
	resp, err := c.stub.ListLedgerEntries(ctx, &ledgerv1.ListLedgerEntriesRequest{
		UserId:                  userID,
		CursorCreatedAtUnixNano: cursorCreatedAtUnixNano,
		CursorId:                cursorID,
		Limit:                   limit,
	})
	if err != nil {
		return nil, errcode.FromGRPCStatus(err)
	}
	return resp, nil
}
