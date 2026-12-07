package service

import (
	"context"
	"strings"

	"github.com/Kaleidoscope-code/payledger/internal/grpcclient"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/pkg/auth"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
)

type AuthService struct {
	users            *repo.UserRepo
	ledger           grpcclient.LedgerClient
	jwtMgr           *auth.JWTManager
	signupBonusCents int64
}

func NewAuthService(users *repo.UserRepo, ledger grpcclient.LedgerClient, jwtMgr *auth.JWTManager, signupBonusCents int64) *AuthService {
	if signupBonusCents < 0 {
		signupBonusCents = 0
	}
	return &AuthService{
		users:            users,
		ledger:           ledger,
		jwtMgr:           jwtMgr,
		signupBonusCents: signupBonusCents,
	}
}

type RegisterResult struct {
	User           *model.User `json:"user"`
	Token          string      `json:"token"`
	AvailableCents int64       `json:"available_cents"`
}

// Register creates a standard user account. Role is ALWAYS assigned server-side as RoleUser,
// and initial balance comes strictly from server-controlled configuration (never client input).
func (s *AuthService) Register(ctx context.Context, username, password string) (*RegisterResult, error) {
	return s.createUser(ctx, username, password, model.RoleUser, s.signupBonusCents)
}

// EnsureAdminUser is an internal/bootstrap helper to seed a controlled admin account.
func (s *AuthService) EnsureAdminUser(ctx context.Context, username, password string) (*model.User, error) {
	username = strings.TrimSpace(username)
	if username == "" || len(password) < 6 {
		return nil, errcode.ErrInvalidParam.WithMessage("invalid admin seed credentials")
	}
	if existing, err := s.users.GetByUsername(ctx, username); err == nil {
		return existing, nil
	}
	res, err := s.createUser(ctx, username, password, model.RoleAdmin, 0)
	if err != nil {
		return nil, err
	}
	return res.User, nil
}

func (s *AuthService) createUser(ctx context.Context, username, password, role string, initialCents int64) (*RegisterResult, error) {
	username = strings.TrimSpace(username)
	if len(username) < 3 || len(password) < 6 {
		return nil, errcode.ErrInvalidParam.WithMessage("username >= 3 chars and password >= 6 chars required")
	}

	hash, err := auth.HashPassword(password)
	if err != nil {
		return nil, errcode.ErrInternal.WithCause(err)
	}

	user := &model.User{
		Username:     username,
		PasswordHash: hash,
		Role:         role,
	}
	if err := s.users.Create(ctx, user); err != nil {
		return nil, err
	}

	acct, err := s.ledger.CreateAccount(ctx, user.ID, "CNY", initialCents)
	if err != nil {
		return nil, err
	}

	token, err := s.jwtMgr.Generate(user.ID, user.Username, user.Role)
	if err != nil {
		return nil, errcode.ErrInternal.WithCause(err)
	}

	return &RegisterResult{
		User:           user,
		Token:          token,
		AvailableCents: acct.GetAvailableCents(),
	}, nil
}

func (s *AuthService) Login(ctx context.Context, username, password string) (string, *model.User, error) {
	u, err := s.users.GetByUsername(ctx, strings.TrimSpace(username))
	if err != nil {
		return "", nil, errcode.ErrUnauthorized.WithMessage("invalid username or password")
	}
	if !auth.CheckPassword(u.PasswordHash, password) {
		return "", nil, errcode.ErrUnauthorized.WithMessage("invalid username or password")
	}
	token, err := s.jwtMgr.Generate(u.ID, u.Username, u.Role)
	if err != nil {
		return "", nil, errcode.ErrInternal.WithCause(err)
	}
	return token, u, nil
}
