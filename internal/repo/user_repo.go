package repo

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
)

type UserRepo struct {
	db *gorm.DB
}

func NewUserRepo(db *gorm.DB) *UserRepo {
	return &UserRepo{db: db}
}

func (r *UserRepo) Create(ctx context.Context, user *model.User) error {
	if err := r.db.WithContext(ctx).Create(user).Error; err != nil {
		if isUniqueConstraintErr(err) {
			return errcode.ErrConflict.WithMessage("username already exists").WithCause(err)
		}
		return errcode.ErrInternal.WithCause(err)
	}
	return nil
}

func (r *UserRepo) GetByUsername(ctx context.Context, username string) (*model.User, error) {
	var u model.User
	err := r.db.WithContext(ctx).Where("username = ?", username).First(&u).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, errcode.ErrNotFound.WithMessage("user not found")
		}
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return &u, nil
}

func (r *UserRepo) GetByID(ctx context.Context, id int64) (*model.User, error) {
	var u model.User
	err := r.db.WithContext(ctx).First(&u, id).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, errcode.ErrNotFound.WithMessage("user not found")
		}
		return nil, errcode.ErrInternal.WithCause(err)
	}
	return &u, nil
}
