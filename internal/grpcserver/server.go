package grpcserver

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"

	ledgerv1 "github.com/Kaleidoscope-code/payledger/api/gen/ledger/v1"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
)

type LedgerServer struct {
	ledgerv1.UnimplementedLedgerServiceServer
	repo *repo.LedgerRepo
}

func NewLedgerServer(ledgerRepo *repo.LedgerRepo) *LedgerServer {
	return &LedgerServer{repo: ledgerRepo}
}

func NewGRPCServer(ledgerRepo *repo.LedgerRepo, log *slog.Logger, internalToken string) *grpc.Server {
	srv := grpc.NewServer(grpc.UnaryInterceptor(UnaryServerInterceptor(log, internalToken)))
	ledgerv1.RegisterLedgerServiceServer(srv, NewLedgerServer(ledgerRepo))
	return srv
}

func (s *LedgerServer) CreateAccount(ctx context.Context, req *ledgerv1.CreateAccountRequest) (*ledgerv1.AccountResponse, error) {
	acct, err := s.repo.CreateAccount(ctx, req.GetUserId(), req.GetCurrency(), req.GetInitialCents())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toAccountResp(acct), nil
}

func (s *LedgerServer) GetAccount(ctx context.Context, req *ledgerv1.GetAccountRequest) (*ledgerv1.AccountResponse, error) {
	acct, err := s.repo.GetAccountByUserID(ctx, req.GetUserId())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toAccountResp(acct), nil
}

func (s *LedgerServer) TopUp(ctx context.Context, req *ledgerv1.TopUpRequest) (*ledgerv1.LedgerOpResponse, error) {
	res, err := s.repo.TopUp(ctx, req.GetUserId(), req.GetBizOrderNo(), req.GetAmountCents(), req.GetRemark())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toOpResp(res), nil
}

func (s *LedgerServer) Freeze(ctx context.Context, req *ledgerv1.FreezeRequest) (*ledgerv1.LedgerOpResponse, error) {
	res, err := s.repo.Freeze(ctx, req.GetUserId(), req.GetBizOrderNo(), req.GetAmountCents(), req.GetRemark())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toOpResp(res), nil
}

func (s *LedgerServer) ConfirmCapture(ctx context.Context, req *ledgerv1.CaptureRequest) (*ledgerv1.LedgerOpResponse, error) {
	res, err := s.repo.ConfirmCapture(ctx, req.GetUserId(), req.GetBizOrderNo(), req.GetAmountCents(), req.GetRemark())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toOpResp(res), nil
}

func (s *LedgerServer) ReleaseFreeze(ctx context.Context, req *ledgerv1.ReleaseRequest) (*ledgerv1.LedgerOpResponse, error) {
	res, err := s.repo.ReleaseFreeze(ctx, req.GetUserId(), req.GetBizOrderNo(), req.GetAmountCents(), req.GetRemark())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toOpResp(res), nil
}

func (s *LedgerServer) RefundCaptured(ctx context.Context, req *ledgerv1.RefundRequest) (*ledgerv1.LedgerOpResponse, error) {
	res, err := s.repo.RefundCaptured(ctx, req.GetUserId(), req.GetBizOrderNo(), req.GetAmountCents(), req.GetRemark())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return toOpResp(res), nil
}

func (s *LedgerServer) GetOrderHold(ctx context.Context, req *ledgerv1.GetOrderHoldRequest) (*ledgerv1.OrderHoldResponse, error) {
	hold, err := s.repo.GetOrderHold(ctx, req.GetBizOrderNo())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	if hold == nil {
		return &ledgerv1.OrderHoldResponse{
			Exists:     false,
			BizOrderNo: req.GetBizOrderNo(),
			Status:     string(model.HoldStatusNone),
		}, nil
	}
	return &ledgerv1.OrderHoldResponse{
		Exists:      true,
		BizOrderNo:  hold.BizOrderNo,
		UserId:      hold.UserID,
		AmountCents: hold.AmountCents,
		Status:      string(hold.Status),
	}, nil
}

func (s *LedgerServer) AuditTrialBalance(ctx context.Context, req *ledgerv1.AuditTrialBalanceRequest) (*ledgerv1.AuditTrialBalanceResponse, error) {
	rep, err := s.repo.AuditTrialBalance(ctx, req.GetUserId())
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	return &ledgerv1.AuditTrialBalanceResponse{
		UserId:                rep.UserID,
		Balanced:              rep.Balanced,
		AccountAvailableCents: rep.AccountAvailableCents,
		LedgerAvailableSum:    rep.LedgerAvailableSum,
		AccountFrozenCents:    rep.AccountFrozenCents,
		LedgerFrozenSum:       rep.LedgerFrozenSum,
		ActiveHoldsSum:        rep.ActiveHoldsSum,
	}, nil
}

func (s *LedgerServer) ListLedgerEntries(ctx context.Context, req *ledgerv1.ListLedgerEntriesRequest) (*ledgerv1.ListLedgerEntriesResponse, error) {
	var cursorTime time.Time
	if req.GetCursorCreatedAtUnixNano() > 0 {
		cursorTime = time.Unix(0, req.GetCursorCreatedAtUnixNano()).UTC()
	}
	page, err := s.repo.ListEntriesCursor(ctx, req.GetUserId(), cursorTime, req.GetCursorId(), int(req.GetLimit()))
	if err != nil {
		return nil, errcode.ToGRPCStatus(err)
	}
	items := make([]*ledgerv1.LedgerEntryItem, 0, len(page.Items))
	for _, it := range page.Items {
		items = append(items, &ledgerv1.LedgerEntryItem{
			Id:                it.ID,
			AccountId:         it.AccountID,
			BizOrderNo:        it.BizOrderNo,
			EntryType:         string(it.EntryType),
			DeltaAvailable:    it.DeltaAvailable,
			DeltaFrozen:       it.DeltaFrozen,
			BalanceAfter:      it.BalanceAfter,
			FrozenAfter:       it.FrozenAfter,
			Remark:            it.Remark,
			CreatedAtUnixNano: it.CreatedAt.UTC().UnixNano(),
		})
	}
	resp := &ledgerv1.ListLedgerEntriesResponse{
		Items:   items,
		HasMore: page.HasMore,
	}
	if page.HasMore {
		resp.NextCursorCreatedAtUnixNano = page.NextCursorCreatedAt.UTC().UnixNano()
		resp.NextCursorId = page.NextCursorID
	}
	return resp, nil
}

func toAccountResp(a *model.Account) *ledgerv1.AccountResponse {
	if a == nil {
		return nil
	}
	return &ledgerv1.AccountResponse{
		AccountId:      a.ID,
		UserId:         a.UserID,
		AvailableCents: a.AvailableCents,
		FrozenCents:    a.FrozenCents,
		Currency:       a.Currency,
		Version:        a.Version,
	}
}

func toOpResp(r *repo.LedgerOpResult) *ledgerv1.LedgerOpResponse {
	return &ledgerv1.LedgerOpResponse{
		EntryId:       r.EntryID,
		IdempotentHit: r.IdempotentHit,
		Account:       toAccountResp(r.Account),
	}
}
